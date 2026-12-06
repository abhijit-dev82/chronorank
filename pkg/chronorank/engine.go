package chronorank

import (
	"time"

	"github.com/abhijit-dev82/chronorank/internal/ring"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

// Engine is safe for concurrent use. Construct it with New and call Close
// when finished. An Engine must never be copied.
type Engine[T Score] struct {
	core ring.Engine[T, Event[T], Snapshot[T]]
}

// New starts one writer and one ordered snapshot publisher.
func New[T Score](cfg Config) (*Engine[T], error) {
	e := new(Engine[T])
	err := e.core.Init(ring.Config{
		CollectStats:       cfg.CollectStats,
		Retention:          cfg.Retention,
		Periods:            cfg.Periods,
		Mode:               score.Mode(cfg.Mode),
		MaxK:               cfg.MaxK,
		FlushInterval:      cfg.FlushInterval,
		ManualFlush:        cfg.ManualFlush,
		MaxEventsPerBucket: cfg.MaxEventsPerBucket,
		Now:                cfg.Now,
	}, topKWithMetadata[T])
	if err != nil {
		return nil, err
	}
	return e, nil
}

// Write accepts one finite score with an event time in [now-Retention, now].
func (e *Engine[T]) Write(event Event[T]) error { return e.core.Write(event) }

// WriteBatch applies events in order using a single processing timestamp.
// On error it returns the number accepted before the rejected event. The
// caller may reuse the slice when WriteBatch returns.
func (e *Engine[T]) WriteBatch(events []Event[T]) (int, error) { return e.core.WriteBatch(events) }

// Flush publishes a coherent generation and waits for its atomic swap.
func (e *Engine[T]) Flush() error { return e.core.Flush() }

// Close publishes accepted writes and stops both loops. It is idempotent.
// The final generation remains readable with a fixed AsOf timestamp.
func (e *Engine[T]) Close() error { return e.core.Close() }

// View pins a published generation, including the data needed by rolling
// queries. Obtain one from Engine.View. Release long-lived views by dropping
// references to them so the garbage collector can reclaim expired buckets.
type View[T Score] struct {
	core ring.View[T, Snapshot[T]]
}

// View loads one immutable generation with a single atomic pointer read.
func (e *Engine[T]) View() View[T] {
	return View[T]{core: e.core.View()}
}

// AsOf returns the watermark of the most recently published generation.
func (e *Engine[T]) AsOf() time.Time { return e.View().AsOf() }

// Aligned returns the published leaderboard for the UTC bucket containing at.
func (e *Engine[T]) Aligned(at time.Time, period time.Duration) (Snapshot[T], error) {
	return e.View().Aligned(at, period)
}

// Rolling returns the published leaderboard over [end-width, end).
func (e *Engine[T]) Rolling(end time.Time, width time.Duration) (Snapshot[T], error) {
	return e.View().Rolling(end, width)
}

// AsOf returns the processing timestamp captured when this generation froze.
func (v View[T]) AsOf() time.Time { return v.core.AsOf() }

// Aligned returns a pre-ranked, allocation-free snapshot for a configured ring
// period. The current bucket includes accepted events through AsOf.
// A bucket whose start has expired returns ErrExpired, even if its tail is
// still retained. Use Rolling to query that tail.
func (v View[T]) Aligned(at time.Time, period time.Duration) (Snapshot[T], error) {
	return v.core.Aligned(at, period)
}

// Rolling ranks all contributions in [end-width, end). Width can be any
// positive duration up to the configured retention. Both endpoints must be within the published
// retention horizon. Each call uses private scratch space and one generation.
func (v View[T]) Rolling(end time.Time, width time.Duration) (Snapshot[T], error) {
	cached, limit, err := v.core.PlanRolling(end, width)
	if err != nil || limit == 0 {
		return cached, err
	}
	scores := make(map[string]T)
	lookup := v.core.Accumulate(end.Add(-width), end, scores)
	return topKWithMetadata(scores, limit, lookup), nil
}
