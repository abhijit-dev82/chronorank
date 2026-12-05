// Package chronorank ranks string keys by their event-time scores over a
// configurable in-memory horizon. An Engine accepts concurrent writes and publishes
// immutable generations for independent, lockless readers.
// A MinuteRanker aggregates events into minute buckets and publishes all
// configured trailing windows and groups at one UTC minute boundary.
package chronorank

import (
	"time"

	"github.com/abhijit-dev82/chronorank/internal/ring"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

// Horizon is the default and maximum retention of the arbitrary-endpoint Engine.
const Horizon = ring.Horizon

// Mode selects the aggregation applied independently to each key.
type Mode uint8

const (
	// Sum adds all contributions, including negative values.
	Sum Mode = Mode(score.Sum)
	// Max keeps the largest observed value, including for all-negative inputs.
	Max Mode = Mode(score.Max)
)

var (
	ErrClosed     = score.ErrClosed
	ErrExpired    = score.ErrExpired
	ErrFuture     = score.ErrFuture
	ErrPeriod     = score.ErrPeriod
	ErrScore      = score.ErrScore
	ErrBucketFull = score.ErrBucketFull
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
