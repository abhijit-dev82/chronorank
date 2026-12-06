package ring

import (
	"maps"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

// View pins a published generation, including the data needed by rolling
// queries. Obtain one from Engine.View. Release long-lived views by dropping
// references to them so the garbage collector can reclaim expired buckets.
type View[T score.Score, S any] struct {
	g    *generation[T, S]
	mode score.Mode
	maxK int
}

// View loads one immutable generation with a single atomic pointer read.
func (e *Engine[T, E, S]) View() View[T, S] {
	return View[T, S]{g: e.current.Load(), mode: e.cfg.Mode, maxK: e.cfg.MaxK}
}

// AsOf returns the processing timestamp captured when this generation froze.
func (v View[T, S]) AsOf() time.Time { return v.g.asOf }

// Aligned returns a pre-ranked, allocation-free snapshot for a configured ring
// period. The current bucket includes accepted events through AsOf.
// A bucket whose start has expired returns ErrExpired, even if its tail is
// still retained. Use Rolling to query that tail.
func (v View[T, S]) Aligned(at time.Time, period time.Duration) (S, error) {
	var empty S
	level, ok := v.g.layout.byPeriod[period]
	if !ok {
		return empty, score.ErrPeriod
	}
	if at.After(v.AsOf()) {
		return empty, score.ErrFuture
	}
	if bucketStart(at, period).Before(v.AsOf().Add(-v.g.layout.retention)) {
		return empty, score.ErrExpired
	}
	if b := v.g.lookup(level, at); b != nil {
		return b.top, nil
	}
	return empty, nil
}

// PlanRolling validates [end-width, end). When one aligned bucket covers the
// interval, it returns that snapshot and a zero limit. Otherwise it returns
// the positive ranking limit to apply after accumulating the range.
func (v View[T, S]) PlanRolling(end time.Time, width time.Duration) (S, int, error) {
	var empty S
	if width <= 0 || width > v.g.layout.retention {
		return empty, 0, score.ErrPeriod
	}
	if end.After(v.AsOf()) {
		return empty, 0, score.ErrFuture
	}
	start := end.Add(-width)
	if start.Before(v.AsOf().Add(-v.g.layout.retention)) {
		return empty, 0, score.ErrExpired
	}
	if level, ok := v.g.layout.byPeriod[width]; ok && bucketStart(start, width).Equal(start) {
		// The entire half-open interval is exactly one published bucket.
		if b := v.g.lookup(level, start); b != nil {
			return b.top, 0, nil
		}
		return empty, 0, nil
	}
	return empty, v.maxK, nil
}

// Accumulate folds the validated interval [start, end) into caller-owned
// scores and returns metadata for keys contributing to this interval.
func (v View[T, S]) Accumulate(start, end time.Time, scores map[string]T) func(string) metadata.Object {
	var labels attributes
	base := v.g.layout.levels[0]
	basePeriod := time.Duration(base.seconds) * time.Second
	for at := bucketStart(start, basePeriod); at.Before(end); at = at.Add(basePeriod) {
		b := v.g.lookup(base, at)
		if b == nil {
			continue
		}
		if labels == nil && len(b.metadata) > 0 {
			labels = make(attributes)
		}
		if !at.Before(start) && !at.Add(basePeriod).After(end) {
			for key, value := range b.scores {
				score.Combine(scores, key, value, v.mode)
			}
			maps.Copy(labels, b.metadata)
			continue
		}
		// A clipped edge needs event timestamps. At most two buckets take
		// this path, and a range inside one bucket visits it just once.
		b.events.accumulate(scores, v.mode, start.Sub(at), end.Sub(at), b.metadata, labels)
	}
	return labels.lookup()
}
