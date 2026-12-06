// Package chronorank ranks string keys by their event-time scores over a
// configurable in-memory horizon. An Engine accepts concurrent writes and publishes
// immutable generations for independent, lockless readers.
// A MinuteRanker aggregates events into minute buckets and publishes all
// configured trailing windows and groups at one UTC minute boundary.
package chronorank

import (
	"time"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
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
	// ErrMetadataConflict indicates different metadata on the same retained key.
	ErrMetadataConflict = metadata.ErrConflict
)

// Config configures one engine. Its zero value selects Sum, K=100, a
// 100-millisecond flush interval, unlimited events per bucket and time.Now.
type Config struct {
	// CollectStats records aggregate state and ingestion counters at each publication.
	CollectStats bool
	// Retention selects the raw-event horizon, in whole minutes up to Horizon.
	// Zero uses Horizon. The default ring layout requires a multiple of 15m.
	Retention time.Duration
	// Periods selects the UTC-aligned ring widths, smallest first. Supply
	// strictly increasing whole minutes up to Retention, for example 5m, 15m,
	// 30m. The smallest ring also stores events for exact rolling queries.
	// An empty list uses 15m, 1h, 6h (where they fit), and Retention.
	Periods       []time.Duration
	Mode          Mode
	MaxK          int
	FlushInterval time.Duration
	// ManualFlush publishes on Flush and Close only. This lets a service
	// coordinate several engines at the same event-time boundary.
	ManualFlush bool
	// MaxEventsPerBucket bounds accepted events in each smallest-period bucket.
	// An excess event returns ErrBucketFull before updating any resolution.
	MaxEventsPerBucket int
	// Now supplies processing time, sampled once per batch or publication.
	// Backward clock steps are clamped to the previous processing time.
	Now func() time.Time
}

// Event is one timestamped contribution. Keys compare by raw string bytes.
type Event[T Score] struct {
	At       time.Time
	Key      string
	Score    T
	Metadata Metadata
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
