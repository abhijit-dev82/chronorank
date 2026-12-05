// Minute-aligned ranking keeps aggregate buckets for event time, with a single
// immutable publication covering every configured interval and group.
package chronorank

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// MinuteConfig configures a MinuteRanker. Retention and Windows must be whole
// minutes. The defaults are 4h retention, Top-100, Sum, and windows of 5m,
// 15m, 1h (where they fit), and the full retention interval.
type MinuteConfig struct {
	Retention time.Duration
	Windows   []time.Duration
	MaxK      int
	Mode      Mode
}

// WindowEvent adds a contribution to one key in one independent leaderboard.
// Group and Key are opaque strings; the empty string is valid for either.
type WindowEvent[T Score] struct {
	At    time.Time
	Group string
	Key   string
	Score T
}

// A minuteBucket has one aggregate per observed group and key. The writer
// alone owns buckets and running totals. Readers only see sorted Top-K copies.
type minuteBucket[T Score] map[string]map[string]T

type minuteWindow[T Score] struct {
	width  time.Duration
	groups map[string]*minuteGroup[T]
}

type minuteGroup[T Score] struct {
	scores map[string]T
	// extra records bucket occurrences beyond the first; most short-lived
	// keys need no entry here. A sum of zero is still an observed key.
	extra map[string]int
	top   Snapshot[T]
	dirty bool
}

type minuteGeneration[T Score] struct {
	end    time.Time
	boards map[time.Duration]map[string]Snapshot[T]
}

// MinuteView pins an immutable generation of completed-window rankings.
type MinuteView[T Score] struct {
	g *minuteGeneration[T]
}

// AsOf is the exclusive end of all boards in this view, or zero before the
// first publication.
func (v MinuteView[T]) AsOf() time.Time {
	if v.g == nil {
		return time.Time{}
	}
	return v.g.end
}

// Top returns the published ranking for [AsOf()-width, AsOf()). An unknown
// group has an empty ranking. An unconfigured width returns ErrPeriod.
// Lookup and indexing the result require no locks, retries, or allocations.
func (v MinuteView[T]) Top(group string, width time.Duration) (Snapshot[T], error) {
	if v.g != nil {
		if groups, ok := v.g.boards[width]; ok {
			return groups[group], nil
		}
	}
	return Snapshot[T]{}, ErrPeriod
}

// MinuteRanker is a multi-group ranker for trailing windows ending on UTC
// minute boundaries. Construct it with NewMinuteRanker. Concurrent writers
// and publishers are serialized; readers access one atomically published view.
// It has no background workers. A MinuteRanker must never be copied.
type MinuteRanker[T Score] struct {
	mu          sync.Mutex
	current     atomic.Pointer[minuteGeneration[T]]
	retention   int64 // minutes
	maxK        int
	mode        Mode
	incremental bool  // integer sum is invertible, including native overflow
	head        int64 // newest open minute, also the end of current running totals
	started     bool
	buckets     map[int64]minuteBucket[T]
	windows     []minuteWindow[T]
	changed     bool
}

// NewMinuteRanker returns an empty ranker. An explicitly supplied window
// list must contain distinct positive minute multiples no wider than retention.
func NewMinuteRanker[T Score](cfg MinuteConfig) (*MinuteRanker[T], error) {
	if cfg.Retention == 0 {
		cfg.Retention = 4 * time.Hour
	}
	if cfg.Retention < time.Minute || cfg.Retention%time.Minute != 0 {
		return nil, fmt.Errorf("%w: retention must be a positive whole number of minutes", ErrPeriod)
	}
	if cfg.MaxK < 0 || (cfg.Mode != Sum && cfg.Mode != Max) {
		return nil, fmt.Errorf("chronorank: invalid minute rank limit or aggregation mode")
	}
	if cfg.MaxK == 0 {
		cfg.MaxK = 100
	}
	if len(cfg.Windows) == 0 {
		cfg.Windows = nil // do not reuse the caller's empty slice capacity
		for _, d := range []time.Duration{5 * time.Minute, 15 * time.Minute, time.Hour} {
			if d < cfg.Retention {
				cfg.Windows = append(cfg.Windows, d)
			}
		}
		cfg.Windows = append(cfg.Windows, cfg.Retention)
	}
	var zero T
	r := &MinuteRanker[T]{
		retention: int64(cfg.Retention / time.Minute), maxK: cfg.MaxK, mode: cfg.Mode,
		incremental: cfg.Mode == Sum && reflect.TypeOf(zero).Kind() == reflect.Int64,
		buckets:     make(map[int64]minuteBucket[T]),
	}
	boards := make(map[time.Duration]map[string]Snapshot[T], len(cfg.Windows))
	for _, width := range cfg.Windows {
		_, duplicate := boards[width]
		if width < time.Minute || width%time.Minute != 0 || width > cfg.Retention || duplicate {
			return nil, fmt.Errorf("%w: invalid or duplicate minute window %s", ErrPeriod, width)
		}
		r.windows = append(r.windows, minuteWindow[T]{width: width, groups: make(map[string]*minuteGroup[T])})
		boards[width] = nil
	}
	r.current.Store(&minuteGeneration[T]{boards: boards})
	return r, nil
}

// View returns the newest complete publication. A held view remains valid
// across writes and subsequent publication and eviction.
func (r *MinuteRanker[T]) View() MinuteView[T] { return MinuteView[T]{r.current.Load()} }

func eventMinute(at time.Time) int64 {
	s := at.Unix()
	m := s / 60
	if s < 0 && s%60 != 0 {
		m--
	}
	return m
}

// WriteBatch processes events in order and returns the accepted prefix on
// error. Events are visible after Publish. Event time drives retention: the
// head is the later of the newest accepted event's minute and the last
// published end. Events in [head-retention, head+1m) remain admissible and
// newer events advance the head. The caller should validate its source clock
// before submitting future-dated events. Input scores must be finite.
func (r *MinuteRanker[T]) WriteBatch(events []WindowEvent[T]) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, e := range events {
		minute := eventMinute(e.At)
		if r.started && minute < r.head-r.retention {
			return i, ErrExpired
		}
		if math.IsNaN(float64(e.Score)) || math.IsInf(float64(e.Score), 0) {
			return i, ErrScore
		}
		r.advance(minute)
		b := r.buckets[minute]
		if b == nil {
			b = make(minuteBucket[T])
			r.buckets[minute] = b
		}
		scores := b[e.Group]
		if scores == nil {
			scores = make(map[string]T)
			b[e.Group] = scores
		}
		if !r.incremental {
			combine(scores, e.Key, e.Score, r.mode)
		} else if minute == r.head {
			// The open minute enters running totals on the next advance.
			scores[e.Key] += e.Score
		} else {
			old, exists := scores[e.Key]
			scores[e.Key] = old + e.Score
			for j := range r.windows {
				w := &r.windows[j]
				if minute >= r.head-int64(w.width/time.Minute) {
					w.group(e.Group).add(e.Key, e.Score, !exists)
				}
			}
		}
		if minute < r.head {
			r.changed = true
		}
	}
	return len(events), nil
}

func (w *minuteWindow[T]) group(name string) *minuteGroup[T] {
	g := w.groups[name]
	if g == nil {
		g = &minuteGroup[T]{scores: make(map[string]T)}
		w.groups[name] = g
	}
	return g
}

func (g *minuteGroup[T]) add(key string, score T, newBucket bool) {
	prev, present := g.scores[key]
	if present && newBucket {
		if g.extra == nil {
			g.extra = make(map[string]int)
		}
		g.extra[key]++
	}
	g.scores[key] = prev + score
	g.dirty = true
}

func (w *minuteWindow[T]) remove(b minuteBucket[T]) {
	for name, scores := range b {
		g := w.groups[name]
		for key, score := range scores {
			extra := g.extra[key]
			if extra == 0 {
				delete(g.scores, key)
				continue
			}
			g.scores[key] -= score
			if extra == 1 {
				delete(g.extra, key)
			} else {
				g.extra[key] = extra - 1
			}
		}
		if len(g.scores) == 0 {
			delete(w.groups, name)
		}
		g.dirty = true
	}
}

// For small advances visit only the elapsed minute IDs. On a long idle gap
// walk the occupied buckets once, independently of the wall-clock gap.
func (r *MinuteRanker[T]) visit(start, end int64, f func(int64, minuteBucket[T])) {
	if end-start <= int64(len(r.buckets)) {
		for m := start; m < end; m++ {
			if b := r.buckets[m]; b != nil {
				f(m, b)
			}
		}
		return
	}
	for m, b := range r.buckets {
		if m >= start && m < end {
			f(m, b)
		}
	}
}

func (r *MinuteRanker[T]) advance(next int64) {
	if !r.started {
		r.head, r.started = next, true
		return
	}
	if next <= r.head {
		return
	}
	if r.incremental {
		for i := range r.windows {
			w := &r.windows[i]
			n := int64(w.width / time.Minute)
			if next-r.head >= n {
				clear(w.groups)
			} else {
				r.visit(r.head-n, next-n, func(_ int64, b minuteBucket[T]) { w.remove(b) })
			}
			// No stored minute can be ahead of the old head. Only its open
			// bucket can enter the new interval, even on a multi-year jump.
			if r.head >= next-n {
				for name, scores := range r.buckets[r.head] {
					g := w.group(name)
					for key, score := range scores {
						g.add(key, score, true)
					}
				}
			}
		}
	}
	r.visit(r.head-r.retention, next-r.retention, func(m int64, _ minuteBucket[T]) { delete(r.buckets, m) })
	r.head = next
	r.changed = true
}

// Publish atomically replaces all boards with [end-width,end) rankings. The
// exclusive end must be a UTC minute boundary at or beyond the head. Passing
// the same end again publishes late arrivals. ErrExpired indicates that end
// precedes the head. A rejected publication leaves all state unchanged.
func (r *MinuteRanker[T]) Publish(end time.Time) error {
	end = end.UTC()
	if end.Unix()%60 != 0 || end.Nanosecond() != 0 {
		return ErrPeriod
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	m := eventMinute(end)
	if r.started && m < r.head {
		return ErrExpired
	}
	r.advance(m)
	previous := r.current.Load()
	if !r.changed && previous.end.Equal(end) {
		return nil
	}
	var boards map[time.Duration]map[string]Snapshot[T]
	if !r.changed {
		boards = previous.boards
	} else if r.incremental {
		boards = make(map[time.Duration]map[string]Snapshot[T], len(r.windows))
		for i := range r.windows {
			w := &r.windows[i]
			groups := make(map[string]Snapshot[T], len(w.groups))
			for name, g := range w.groups {
				if g.dirty {
					g.top = topK(g.scores, r.maxK)
					g.dirty = false
				}
				groups[name] = g.top
			}
			boards[w.width] = groups
		}
	} else {
		boards = r.aggregateBoards()
	}
	r.current.Store(&minuteGeneration[T]{end: end, boards: boards})
	r.changed = false
	return nil
}

// Floating-point subtraction cannot in general undo addition; neither can
// MAX be inverted. Re-aggregate these modes from the retained minute scores,
// in chronological order to keep floating-point grouping reproducible.
func (r *MinuteRanker[T]) aggregateBoards() map[time.Duration]map[string]Snapshot[T] {
	minutes := make([]int64, 0, len(r.buckets))
	for m := range r.buckets {
		if m < r.head {
			minutes = append(minutes, m)
		}
	}
	slices.Sort(minutes)
	boards := make(map[time.Duration]map[string]Snapshot[T], len(r.windows))
	for _, w := range r.windows {
		totals := make(minuteBucket[T])
		first, _ := slices.BinarySearch(minutes, r.head-int64(w.width/time.Minute))
		for _, m := range minutes[first:] {
			for group, part := range r.buckets[m] {
				scores := totals[group]
				if scores == nil {
					scores = make(map[string]T)
					totals[group] = scores
				}
				for key, value := range part {
					combine(scores, key, value, r.mode)
				}
			}
		}
		groups := make(map[string]Snapshot[T], len(totals))
		for name, scores := range totals {
			groups[name] = topK(scores, r.maxK)
		}
		boards[w.width] = groups
	}
	return boards
}
