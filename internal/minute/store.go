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

	"github.com/abhijit-dev82/chronorank/internal/instrument"
	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

// Config sets the minute retention, published intervals and ranking policy.
type Config struct {
	MillisecondPrecision bool
	CollectStats         bool
	Retention            time.Duration
	Windows              []time.Duration
	MaxK                 int
	Mode                 score.Mode
}

type event[T score.Score] struct {
	At       time.Time
	Group    string
	Key      string
	Score    T
	Metadata metadata.Object
}

// Store owns the mutable buckets and immutable published generation. Call
// Init on a new Store before use. An initialized Store must never be copied.
type Store[T score.Score, S any] struct {
	stats        *instrument.Collector
	mu           sync.Mutex
	publishMu    sync.Mutex
	rank         func(map[string]T, int, func(string) metadata.Object) S
	current      atomic.Pointer[generation[T, S]]
	retention    int64 // minutes
	maxK         int
	mode         score.Mode
	incremental  bool  // integer sum is invertible, including native overflow
	milliseconds bool  // retain per-key observations for partial-minute queries
	head         int64 // newest open minute used for writer-side admission and expiry
	started      bool
	buckets      map[int64]*writerBucket[T]
	attributes   map[string]map[string]keyMetadata // only groups that use metadata
	windows      []window[T, S]
	changed      bool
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
	if cfg.CollectStats {
		r.stats = new(instrument.Collector)
	}
	r.rank = rank
	r.retention = int64(cfg.Retention / time.Minute)
	r.maxK = cfg.MaxK
	r.mode = cfg.Mode
	r.milliseconds = cfg.MillisecondPrecision
	r.incremental = cfg.Mode == score.Sum && reflect.TypeOf(zero).Kind() == reflect.Int64
	r.buckets = make(map[int64]*writerBucket[T])
	boards := make(map[time.Duration]map[string]S, len(cfg.Windows))
	for _, width := range cfg.Windows {
		_, duplicate := boards[width]
		if width < time.Minute || width%time.Minute != 0 || width > cfg.Retention || duplicate {
			return fmt.Errorf("%w: invalid or duplicate minute window %s", score.ErrPeriod, width)
		}
		r.windows = append(r.windows, window[T, S]{width: width, groups: make(map[string]*group[T, S])})
		boards[width] = nil
	}
	r.current.Store(&generation[T, S]{boards: boards, milliseconds: r.milliseconds})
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
}](r *Store[T, S], events []E) (accepted int, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stats != nil {
		defer func() {
			r.stats.Live.Accepted += uint64(accepted)
			if err != nil {
				r.stats.Live.Rejected++
			}
		}()
	}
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
			b = new(writerBucket[T])
			r.buckets[minute] = b
			if r.stats != nil {
				r.stats.Live.OccupiedBuckets++
			}
		}
		if e.Metadata != (metadata.Object{}) {
			e.Metadata = r.attributes[e.Group][e.Key].value
		}
		newKey, changed := b.write(e.Group, e.Key, e.Score, e.Metadata, r.mode)
		if r.milliseconds {
			// Even a zero SUM or a sub-maximal MAX may be the only
			// observation for this key within a narrower interval.
			b.appendSample(e.Group, e.Key, sample[T]{Offset: millisecondOffset(e.At), Value: e.Score})
			changed = true
		}
		if r.stats != nil {
			r.recordWrite(b, e.Group, minute, newKey)
		}
		if changed && minute < r.head {
			r.changed = true
		}
	}
	return len(events), nil
}

// For small advances visit only the elapsed minute IDs. On a long idle gap
// walk the occupied buckets once, independently of the wall-clock gap.
func visit[B any](buckets map[int64]B, start, end int64, f func(int64, B)) {
	if end-start <= int64(len(buckets)) {
		for m := start; m < end; m++ {
			if b, ok := buckets[m]; ok {
				f(m, b)
			}
		}
		return
	}
	for m, b := range buckets {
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
	visit(r.buckets, r.head-r.retention, next-r.retention, func(m int64, b *writerBucket[T]) {
		if r.attributes != nil {
			r.expireMetadata(m, b)
		}
		if r.stats != nil {
			s := &r.stats.Live
			s.OccupiedBuckets--
			s.BucketKeys -= b.statsKeys
			s.BucketGroups -= b.statsGroups
			s.EvictedBucketKeys += b.statsKeys
		}
		delete(r.buckets, m)
	})
	r.head = next
	r.changed = true
}
