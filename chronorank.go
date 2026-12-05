// Package chronorank ranks string keys by their event-time scores over a
// configurable in-memory horizon. An Engine accepts concurrent writes and publishes
// immutable generations for independent, lockless readers.
package chronorank

import (
	"errors"
	"time"
)

// Horizon is the default and maximum retention of the arbitrary-endpoint Engine.
const Horizon = 24 * time.Hour

// Mode selects the aggregation applied independently to each key.
type Mode uint8

const (
	// Sum adds all contributions, including negative values.
	Sum Mode = iota
	// Max keeps the largest observed value, including for all-negative inputs.
	Max
)

var (
	ErrClosed     = errors.New("chronorank: engine closed")
	ErrExpired    = errors.New("chronorank: outside retained history")
	ErrFuture     = errors.New("chronorank: timestamp ahead of watermark")
	ErrPeriod     = errors.New("chronorank: unsupported period")
	ErrScore      = errors.New("chronorank: score must be finite")
	ErrBucketFull = errors.New("chronorank: base bucket event limit reached")
)

// Config configures one engine. Its zero value selects Sum, K=100, a
// 100-millisecond flush interval, unlimited events per bucket and time.Now.
type Config struct {
	// Retention selects the raw-event horizon, a multiple of 15 minutes up to
	// 24 hours. Zero uses Horizon. Use MinuteConfig for minute-only aggregates.
	Retention     time.Duration
	Mode          Mode
	MaxK          int
	FlushInterval time.Duration
	// MaxEventsPerBucket bounds accepted events in each UTC 15-minute bucket.
	// An excess event returns ErrBucketFull before updating any resolution.
	MaxEventsPerBucket int
	// Now supplies processing time, sampled once per batch or publication.
	// Backward clock steps are clamped to the previous processing time.
	Now func() time.Time
}

// Event is one timestamped contribution. Keys compare by raw string bytes.
type Event[T Score] struct {
	At    time.Time
	Key   string
	Score T
}

// Writer acknowledges ingestion independently of publication. Flush waits for
// all previously acknowledged writes to be visible to subsequent readers.
type Writer[T Score] interface {
	Write(Event[T]) error
	WriteBatch([]Event[T]) (int, error)
	Flush() error
}

// LocklessReader reads published data. A View pins all calls to one generation.
type LocklessReader[T Score] interface {
	AsOf() time.Time
	Aligned(at time.Time, period time.Duration) (Snapshot[T], error)
	Rolling(end time.Time, width time.Duration) (Snapshot[T], error)
}

func combine[T Score](scores map[string]T, key string, value T, mode Mode) {
	if mode == Sum {
		scores[key] += value
	} else if current, exists := scores[key]; !exists || value > current {
		scores[key] = value
	}
}
