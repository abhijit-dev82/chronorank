package chronorank

import "time"

const basePeriod = 15 * time.Minute

// View pins a published generation, including the data needed by rolling
// queries. Obtain one from Engine.View. Release long-lived views by dropping
// references to them so the garbage collector can reclaim expired buckets.
type View[T Score] struct {
	g    *generation[T]
	mode Mode
	maxK int
}

// View loads one immutable generation with a single atomic pointer read.
func (e *Engine[T]) View() View[T] {
	return View[T]{g: e.current.Load(), mode: e.cfg.Mode, maxK: e.cfg.MaxK}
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
func (v View[T]) AsOf() time.Time { return v.g.asOf }

// Aligned returns a pre-ranked, allocation-free snapshot for a retained 15m, 1h,
// 6h or full-retention bucket. The current bucket includes accepted events through AsOf.
// A bucket whose start has expired returns ErrExpired, even if its tail is
// still retained. Use Rolling to query that tail.
func (v View[T]) Aligned(at time.Time, period time.Duration) (Snapshot[T], error) {
	var empty Snapshot[T]
	if !v.g.layout.aligned(period) {
		return empty, ErrPeriod
	}
	if at.After(v.AsOf()) {
		return empty, ErrFuture
	}
	if bucketStart(at, period).Before(v.AsOf().Add(-v.g.layout.retention)) {
		return empty, ErrExpired
	}
	if b := v.g.lookup(period, at); b != nil {
		return b.top, nil
	}
	return empty, nil
}

// Rolling ranks all contributions in [end-width, end). Width can be any
// positive duration up to the configured retention. Both endpoints must be within the published
// retention horizon. Each call uses private scratch space and one generation.
func (v View[T]) Rolling(end time.Time, width time.Duration) (Snapshot[T], error) {
	var empty Snapshot[T]
	if width <= 0 || width > v.g.layout.retention {
		return empty, ErrPeriod
	}
	if end.After(v.AsOf()) {
		return empty, ErrFuture
	}
	start := end.Add(-width)
	if start.Before(v.AsOf().Add(-v.g.layout.retention)) {
		return empty, ErrExpired
	}
	if v.g.layout.aligned(width) && bucketStart(start, width).Equal(start) {
		// The entire half-open interval is exactly one published bucket.
		if b := v.g.lookup(width, start); b != nil {
			return b.top, nil
		}
		return empty, nil
	}
	scores := make(map[string]T)
	for at := bucketStart(start, basePeriod); at.Before(end); at = at.Add(basePeriod) {
		b := v.g.lookup(basePeriod, at)
		if b == nil {
			continue
		}
		if !at.Before(start) && !at.Add(basePeriod).After(end) {
			for key, value := range b.scores {
				combine(scores, key, value, v.mode)
			}
			continue
		}
		// A clipped edge needs event timestamps. At most two buckets take
		// this path, and a range inside one bucket visits it just once.
		b.events.accumulate(scores, v.mode, start.Sub(at), end.Sub(at))
	}
	return topK(scores, v.maxK), nil
}
