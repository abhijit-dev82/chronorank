package minute

import (
	"slices"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/instrument"
	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

type generation[T score.Score, S any] struct {
	end          time.Time
	watermark    time.Time
	revision     uint64
	boards       map[time.Duration]map[string]S
	buckets      map[int64]*bucketData[T] // closed minutes only
	minutes      []int64                  // occupied minutes in ascending order
	mode         score.Mode
	maxK         int
	retention    int64
	milliseconds bool
	rank         func(map[string]T, int, func(string) metadata.Object) S
}

type View[T score.Score, S any] struct {
	g *generation[T, S]
}

func (v View[T, S]) AsOf() time.Time {
	if v.g == nil {
		return time.Time{}
	}
	return v.g.end
}

func (v View[T, S]) Top(group string, width time.Duration) (S, error) {
	if v.g != nil {
		if groups, ok := v.g.boards[width]; ok {
			return groups[group], nil
		}
	}
	var zero S
	return zero, score.ErrPeriod
}

func (r *Store[T, S]) View() View[T, S] { return View[T, S]{r.current.Load()} }

type change[T score.Score] struct {
	writer *writerBucket[T]
	base   *bucketData[T]
	patch  *bucketData[T]
}

// Publish detaches the writer's accumulated changes in one critical section.
// While ranking, the writer can consult the frozen patch for prior values, but
// puts subsequent changes into a new map. Only publishers serialize on
// publishMu; previous views stay readable through the entire operation.
func (r *Store[T, S]) Publish(end time.Time) error {
	return r.publish(end, nil)
}

func (r *Store[T, S]) PublishWithWatermark(end, watermark time.Time) error {
	watermark = watermark.UTC()
	return r.publish(end, &watermark)
}

func (r *Store[T, S]) publish(end time.Time, claim *time.Time) error {
	end = end.UTC()
	if end.Unix()%60 != 0 || end.Nanosecond() != 0 {
		return score.ErrPeriod
	}
	r.publishMu.Lock()
	defer r.publishMu.Unlock()
	var started time.Time
	if r.stats != nil {
		started = time.Now()
	}
	r.mu.Lock()
	m := eventMinute(end)
	if r.started && m < r.head {
		r.mu.Unlock()
		return score.ErrExpired
	}
	r.advance(m)
	previous := r.current.Load()
	var sample instrument.Statistics
	if r.stats != nil {
		sample = r.stats.Live
		sample.AsOf = end
	}
	watermark := previous.watermark
	if claim != nil {
		watermark = *claim
	}
	if previous.revision != 0 && !r.changed && previous.end.Equal(end) {
		if !previous.watermark.Equal(watermark) {
			next := *previous
			next.revision++
			next.watermark = watermark
			r.current.Store(&next)
		}
		if r.stats != nil {
			last, _ := r.stats.Read()
			sample.WindowKeys, sample.PublishedRows = last.WindowKeys, last.PublishedRows
			r.stats.Finish(sample, started)
		}
		r.mu.Unlock()
		return nil
	}

	next := &generation[T, S]{
		end: end, revision: previous.revision + 1, watermark: watermark,
		buckets: make(map[int64]*bucketData[T], len(r.buckets)),
		minutes: make([]int64, 0, len(r.buckets)),
		boards:  make(map[time.Duration]map[string]S, len(r.windows)),
		mode:    r.mode, maxK: r.maxK, retention: r.retention, rank: r.rank,
		milliseconds: r.milliseconds,
	}
	changes := make(map[int64]change[T])
	for minute, b := range r.buckets {
		if minute == m {
			continue // the open minute cannot affect this publication
		}
		next.minutes = append(next.minutes, minute)
		next.buckets[minute] = b.base
		if b.pending != nil {
			b.frozen, b.pending = b.pending, nil
			changes[minute] = change[T]{b, b.base, b.frozen}
		}
	}
	r.changed = false
	r.mu.Unlock()

	slices.Sort(next.minutes)
	for minute, c := range changes {
		next.buckets[minute] = mergeBucket(c.base, c.patch)
	}
	for i := range r.windows {
		w := &r.windows[i]
		if r.incremental {
			w.refresh(previous, next, changes)
			boards := make(map[string]S, len(w.groups))
			for name, g := range w.groups {
				if g.dirty {
					g.top = next.rank(g.scores, next.maxK, labelLookup(g.labels))
					g.dirty = false
				}
				if r.stats != nil {
					sample.WindowKeys += uint64(len(g.scores))
					sample.PublishedRows += uint64(min(len(g.scores), r.maxK))
				}
				boards[name] = g.top
			}
			next.boards[w.width] = boards
		} else {
			boards, rows := next.aggregateBoards(m-int64(w.width/time.Minute), m)
			next.boards[w.width] = boards
			sample.PublishedRows += rows
		}
	}

	r.mu.Lock()
	for minute, c := range changes {
		c.writer.base, c.writer.frozen = next.buckets[minute], nil
	}
	r.current.Store(next)
	if r.stats != nil {
		r.stats.Finish(sample, started)
	}
	r.mu.Unlock()
	return nil
}

func labelLookup(labels map[string]metadata.Object) func(string) metadata.Object {
	if len(labels) == 0 {
		return nil
	}
	return func(k string) metadata.Object { return labels[k] }
}

func (g *generation[T, S]) interval(start, end int64) []int64 {
	i, _ := slices.BinarySearch(g.minutes, start)
	j, _ := slices.BinarySearch(g.minutes, end)
	return g.minutes[i:j]
}

// Neither floating-point SUM nor MAX can be inverted. Fold complete minute
// aggregates chronologically with the same rules as the retained-range API.
func (g *generation[T, S]) aggregateBoards(start, end int64) (map[string]S, uint64) {
	totals := make(bucket[T])
	attributes := make(labels)
	for _, m := range g.interval(start, end) {
		for name, part := range g.buckets[m].scores {
			ts := totals[name]
			if ts == nil {
				ts = make(map[string]T)
				totals[name] = ts
			}
			for key, value := range part {
				score.Combine(ts, key, value, g.mode)
			}
			if attrs := g.buckets[m].labels[name]; len(attrs) > 0 {
				if attributes[name] == nil {
					attributes[name] = make(map[string]metadata.Object)
				}
				for k, v := range attrs {
					attributes[name][k] = v
				}
			}
		}
	}
	var rows uint64
	groups := make(map[string]S, len(totals))
	for name, scores := range totals {
		rows += uint64(min(len(scores), g.maxK))
		groups[name] = g.rank(scores, g.maxK, labelLookup(attributes[name]))
	}
	return groups, rows
}
