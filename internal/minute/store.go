// Package minute stores grouped event-time aggregates and publishes immutable
// leaderboards for trailing windows ending on UTC minute boundaries.
package minute

import (
	"fmt"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

// Config sets the minute retention, published intervals and ranking policy.
type Config struct {
	Retention time.Duration
	Windows   []time.Duration
	MaxK      int
	Mode      score.Mode
}

type event[T score.Score] struct {
	At       time.Time
	Group    string
	Key      string
	Score    T
	Metadata metadata.Object
}

// A bucket has one aggregate per observed group and key. The writer
// alone owns buckets and running totals. Readers only see sorted Top-K copies.
type bucket[T score.Score] map[string]map[string]T

// Store owns the mutable buckets and immutable published generation. Call
// Init on a new Store before use. An initialized Store must never be copied.
type Store[T score.Score, S any] struct {
	mu          sync.Mutex
	rank        func(map[string]T, int, func(string) metadata.Object) S
	current     atomic.Pointer[generation[S]]
	retention   int64 // minutes
	maxK        int
	mode        score.Mode
	incremental bool  // integer sum is invertible, including native overflow
	head        int64 // newest open minute, also the end of current running totals
	started     bool
	buckets     map[int64]bucket[T]
	attributes  map[string]map[string]keyMetadata // only groups that use metadata
	windows     []window[T, S]
	changed     bool
}

// Init configures a new Store. rank materializes an immutable snapshot from
// the scores without retaining mutable table storage.
func (r *Store[T, S]) Init(cfg Config, rank func(map[string]T, int, func(string) metadata.Object) S) error {
	if cfg.Retention == 0 {
		cfg.Retention = 4 * time.Hour
	}
	if cfg.Retention < time.Minute || cfg.Retention%time.Minute != 0 {
		return fmt.Errorf("%w: retention must be a positive whole number of minutes", score.ErrPeriod)
	}
	if cfg.MaxK < 0 || (cfg.Mode != score.Sum && cfg.Mode != score.Max) {
		return fmt.Errorf("chronorank: invalid minute rank limit or aggregation mode")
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
	r.rank = rank
	r.retention = int64(cfg.Retention / time.Minute)
	r.maxK = cfg.MaxK
	r.mode = cfg.Mode
	r.incremental = cfg.Mode == score.Sum && reflect.TypeOf(zero).Kind() == reflect.Int64
	r.buckets = make(map[int64]bucket[T])
	boards := make(map[time.Duration]map[string]S, len(cfg.Windows))
	for _, width := range cfg.Windows {
		_, duplicate := boards[width]
		if width < time.Minute || width%time.Minute != 0 || width > cfg.Retention || duplicate {
			return fmt.Errorf("%w: invalid or duplicate minute window %s", score.ErrPeriod, width)
		}
		r.windows = append(r.windows, window[T, S]{width: width, groups: make(map[string]*group[T, S])})
		boards[width] = nil
	}
	r.current.Store(&generation[S]{boards: boards})
	return nil
}

func eventMinute(at time.Time) int64 {
	s := at.Unix()
	m := s / 60
	if s < 0 && s%60 != 0 {
		m--
	}
	return m
}

// WriteBatch accepts the facade's event slice directly. Structural conversion
// reads each value without allocating a second slice or exposing private state.
func WriteBatch[T score.Score, S any, E ~struct {
	At       time.Time
	Group    string
	Key      string
	Score    T
	Metadata metadata.Object
}](r *Store[T, S], events []E) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range events {
		e := event[T](events[i])
		minute := eventMinute(e.At)
		if r.started && minute < r.head-r.retention {
			return i, score.ErrExpired
		}
		if math.IsNaN(float64(e.Score)) || math.IsInf(float64(e.Score), 0) {
			return i, score.ErrScore
		}
		if r.attributes != nil || e.Metadata != (metadata.Object{}) {
			if err := r.trackMetadata(e.Group, e.Key, e.Metadata, minute); err != nil {
				return i, err
			}
		}
		r.advance(minute)
		b := r.buckets[minute]
		if b == nil {
			b = make(bucket[T])
			r.buckets[minute] = b
		}
		scores := b[e.Group]
		if scores == nil {
			scores = make(map[string]T)
			b[e.Group] = scores
		}
		if !r.incremental {
			score.Combine(scores, e.Key, e.Score, r.mode)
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

// For small advances visit only the elapsed minute IDs. On a long idle gap
// walk the occupied buckets once, independently of the wall-clock gap.
func (r *Store[T, S]) visit(start, end int64, f func(int64, bucket[T])) {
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

func (r *Store[T, S]) advance(next int64) {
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
				r.visit(r.head-n, next-n, func(_ int64, b bucket[T]) { w.remove(b) })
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
	r.visit(r.head-r.retention, next-r.retention, func(m int64, b bucket[T]) {
		if r.attributes != nil {
			r.expireMetadata(m, b)
		}
		delete(r.buckets, m)
	})
	r.head = next
	r.changed = true
}
