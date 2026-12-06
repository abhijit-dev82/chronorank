// Package ring implements immutable rankings over raw event-time windows.
package ring

import (
	"fmt"
	"maps"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/instrument"
	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

// A retained interval can intersect two buckets with the same modulo index.
type ringLevel struct {
	seconds int64
	count   int
	offset  int
}

// The immutable layout is shared by the writer and every published generation.
type ringLayout struct {
	retention time.Duration
	levels    []ringLevel
	byPeriod  map[time.Duration]ringLevel
	slots     int
}

func newLayout(retention time.Duration, periods []time.Duration) (*ringLayout, error) {
	if retention < time.Minute || retention > Horizon || retention%time.Minute != 0 {
		return nil, fmt.Errorf("%w: raw retention must be whole minutes from 1m to 24h", score.ErrPeriod)
	}
	if len(periods) == 0 {
		if retention%(15*time.Minute) != 0 {
			return nil, fmt.Errorf("%w: default rings require a retention multiple of 15m", score.ErrPeriod)
		}
		periods = nil // do not use the capacity of a caller's empty slice
		for _, period := range []time.Duration{15 * time.Minute, time.Hour, 6 * time.Hour} {
			if period < retention {
				periods = append(periods, period)
			}
		}
		periods = append(periods, retention)
	}
	l := &ringLayout{retention: retention, byPeriod: make(map[time.Duration]ringLevel)}
	var previous time.Duration
	for _, period := range periods {
		if period <= previous || period > retention || period%time.Minute != 0 {
			return nil, fmt.Errorf("%w: ring widths must be strictly increasing whole minutes within retention, got %s after %s", score.ErrPeriod, period, previous)
		}
		count := int((retention + period - 1) / period)
		level := ringLevel{seconds: int64(period / time.Second), count: count, offset: l.slots}
		l.levels = append(l.levels, level)
		l.byPeriod[period] = level
		l.slots += count + 1 // one extra slot covers the partially retained oldest bucket
		previous = period
	}
	return l, nil
}

// Epoch alignment uses floor division, including for timestamps before 1970.
func floorSecond(second, width int64) int64 {
	remainder := second % width
	if remainder < 0 {
		remainder += width
	}
	return second - remainder
}

func bucketStart(at time.Time, period time.Duration) time.Time {
	return time.Unix(floorSecond(at.Unix(), int64(period/time.Second)), 0).UTC()
}

func (r ringLevel) index(start int64) int {
	index := (start / r.seconds) % int64(r.count)
	if index < 0 {
		index += int64(r.count)
	}
	return r.offset + int(index)
}

func (r ringLevel) overflow() int { return r.offset + r.count }

const eventsPerPage = 256

// An offset into a base bucket carries full nanosecond precision in
// eight bytes. Keeping records in fixed pages avoids moving a hot bucket's
// entire history when it grows.
type eventRecord[T score.Score] struct {
	offset time.Duration
	key    string
	score  T
}

type eventLog[T score.Score] struct {
	pages []*[eventsPerPage]eventRecord[T]
	count int
}

func (l *eventLog[T]) append(offset time.Duration, key string, score T) {
	i := l.count % eventsPerPage
	if i == 0 {
		l.pages = append(l.pages, new([eventsPerPage]eventRecord[T]))
	}
	l.pages[len(l.pages)-1][i] = eventRecord[T]{offset: offset, key: key, score: score}
	l.count++
}

// The count restricts readers to initialized records in the last page.
// Future appends only touch distinct records and new directory entries.
func (l eventLog[T]) prefix() eventLog[T] {
	l.pages = l.pages[:len(l.pages):len(l.pages)]
	return l
}

func (l *eventLog[T]) accumulate(scores map[string]T, mode score.Mode, from, until time.Duration, labels, result attributes) {
	remaining := l.count
	for _, page := range l.pages {
		n := min(remaining, eventsPerPage)
		for _, event := range page[:n] {
			if event.offset >= from && event.offset < until {
				score.Combine(scores, event.key, event.score, mode)
				if labels != nil {
					if value, ok := labels[event.key]; ok {
						result[event.key] = value
					}
				}
			}
		}
		remaining -= n
	}
}

// Only the writer goroutine accesses a state. A bucket with an empty map is
// vacant, so epoch zero is a valid window start. A clean bucket holds its most
// recently detached view, which can be reused across publication generations.
type state[T score.Score, S any] struct {
	stats      *instrument.Collector
	layout     *ringLayout
	buckets    []writeBucket[T, S]
	identities map[string]keyIdentity
}

type writeBucket[T score.Score, S any] struct {
	windowStart int64
	scores      map[string]T
	events      eventLog[T] // base resolution only
	metadata    attributes
	view        *bucketView[T, S]
	dirty       bool
}

func (s *state[T, S]) clear(b *writeBucket[T, S]) {
	// The base bucket holding a key's newest observation owns its identity.
	// A late write in an older bucket must not move that ownership backward.
	if s.identities != nil && b.events.count > 0 {
		for key := range b.scores {
			record, ok := s.identities[key]
			if ok && floorSecond(record.latest.Unix(), s.layout.levels[0].seconds) == b.windowStart {
				delete(s.identities, key)
			}
		}
		if len(s.identities) == 0 {
			s.identities = nil
		}
	}
	if s.stats != nil {
		s.stats.Live.EvictedBucketKeys += uint64(len(b.scores))
	}
	clear(b.scores)
	b.metadata = nil
	// Readers can hold an earlier immutable prefix. Never clear or reuse an
	// expired bucket's pages, even after dropping our view reference.
	b.events = eventLog[T]{}
	b.view = nil
	b.dirty = false
	b.windowStart = 0
}

// Claim a slot for start. Two *live* occupants of an index must be the
// oldest and newest buckets. Keep the newer occupant in the primary slot,
// regardless of their event arrival order.
func (s *state[T, S]) claim(r ringLevel, start, cutoff int64) *writeBucket[T, S] {
	b := &s.buckets[r.index(start)]
	if len(b.scores) > 0 {
		if b.windowStart == start {
			return b
		}
		if b.windowStart >= floorSecond(cutoff, r.seconds) {
			overflow := &s.buckets[r.overflow()]
			if b.windowStart < start {
				// Any previous overflow occupant has already aged out.
				*b, *overflow = *overflow, *b
			} else {
				b = overflow
				if len(b.scores) > 0 && b.windowStart == start {
					return b
				}
			}
		}
		s.clear(b)
	}
	b.windowStart = start
	if b.scores == nil {
		b.scores = make(map[string]T)
	}
	return b
}

func (s *state[T, S]) add(at time.Time, key string, value T, attrs metadata.Object, mode score.Mode, limit int, now time.Time) error {
	second := at.Unix()
	cutoff := now.Add(-s.layout.retention)
	base := s.layout.levels[0]
	b := s.claim(base, floorSecond(second, base.seconds), cutoff.Unix())
	// Check admission before updating any aggregate. The cap covers all raw
	// events in this bucket, including the retained fringe at rollover.
	if limit > 0 && b.events.count >= limit {
		return score.ErrBucketFull
	}
	attrs, err := s.acceptMetadata(at, cutoff, key, attrs)
	if err != nil {
		return err
	}
	offset := time.Duration(second-b.windowStart)*time.Second + time.Duration(at.Nanosecond())
	b.events.append(offset, key, value)
	b.combine(key, value, attrs, mode)
	for _, r := range s.layout.levels[1:] {
		b = s.claim(r, floorSecond(second, r.seconds), cutoff.Unix())
		b.combine(key, value, attrs, mode)
	}
	return nil
}

// One atomic root load selects all the views from one publication. A detached
// view is completed by the ordered publisher before its generation is visible.
type generation[T score.Score, S any] struct {
	asOf    time.Time
	layout  *ringLayout
	buckets []*bucketView[T, S]
	pending []*bucketView[T, S]
}

type bucketView[T score.Score, S any] struct {
	windowStart int64
	top         S
	scores      map[string]T
	events      eventLog[T]
	metadata    attributes
}

func (g *generation[T, S]) lookup(r ringLevel, at time.Time) *bucketView[T, S] {
	start := floorSecond(at.Unix(), r.seconds)
	if b := g.buckets[r.index(start)]; b != nil && b.windowStart == start {
		return b
	}
	if b := g.buckets[r.overflow()]; b != nil && b.windowStart == start {
		return b
	}
	return nil
}

// freeze runs on the writer. Cloning dirty maps gives the publisher its own
// input for heap selection while writes continue. Sharing a length/capacity-
// limited prefix of the append-only base event log requires no event copies.
func (s *state[T, S]) freeze(now time.Time) *generation[T, S] {
	g := &generation[T, S]{asOf: now.UTC(), layout: s.layout, buckets: make([]*bucketView[T, S], s.layout.slots)}
	cutoff := now.Add(-s.layout.retention).Unix()
	for _, r := range g.layout.levels {
		oldest := floorSecond(cutoff, r.seconds)
		for i := r.offset; i <= r.overflow(); i++ {
			b := &s.buckets[i]
			if len(b.scores) == 0 {
				continue
			}
			if b.windowStart < oldest {
				s.clear(b)
				continue
			}
			if b.dirty {
				b.view = &bucketView[T, S]{
					windowStart: b.windowStart,
					scores:      maps.Clone(b.scores),
					events:      b.events.prefix(),
					metadata:    maps.Clone(b.metadata),
				}
				g.pending = append(g.pending, b.view)
				b.dirty = false
			}
			g.buckets[i] = b.view
		}
	}
	return g
}

// rank runs on the single publisher, once per generation in freeze order.
// Only base views need complete score tables after ranking, for exact rolling
// queries. Every nonempty base view has a nonempty event log.
func (g *generation[T, S]) rank(maxK int, topK func(map[string]T, int, func(string) metadata.Object) S) {
	for _, b := range g.pending {
		b.top = topK(b.scores, maxK, b.metadata.lookup())
		if b.events.count == 0 {
			b.scores = nil
			b.metadata = nil
		}
	}
	g.pending = nil
}
