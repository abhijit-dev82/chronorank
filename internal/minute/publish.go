package minute

import (
	"slices"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/score"
)

type generation[S any] struct {
	end    time.Time
	boards map[time.Duration]map[string]S
}

// View pins an immutable generation of completed-window rankings.
type View[S any] struct {
	g *generation[S]
}

// AsOf is the exclusive end of all boards in this view, or zero before the
// first publication.
func (v View[S]) AsOf() time.Time {
	if v.g == nil {
		return time.Time{}
	}
	return v.g.end
}

// Top returns the published ranking for [AsOf()-width, AsOf()). An unknown
// group has an empty ranking. An unconfigured width returns ErrPeriod.
// Lookup and indexing the result require no locks, retries, or allocations.
func (v View[S]) Top(group string, width time.Duration) (S, error) {
	if v.g != nil {
		if groups, ok := v.g.boards[width]; ok {
			return groups[group], nil
		}
	}
	var zero S
	return zero, score.ErrPeriod
}

// View returns the newest complete publication. A held view remains valid
// across writes and subsequent publication and eviction.
func (r *Store[T, S]) View() View[S] { return View[S]{r.current.Load()} }

// Publish atomically replaces all boards with [end-width,end) rankings. The
// exclusive end must be a UTC minute boundary at or beyond the head. Passing
// the same end again publishes late arrivals. ErrExpired indicates that end
// precedes the head. A rejected publication leaves all state unchanged.
func (r *Store[T, S]) Publish(end time.Time) error {
	end = end.UTC()
	if end.Unix()%60 != 0 || end.Nanosecond() != 0 {
		return score.ErrPeriod
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	m := eventMinute(end)
	if r.started && m < r.head {
		return score.ErrExpired
	}
	r.advance(m)
	previous := r.current.Load()
	if !r.changed && previous.end.Equal(end) {
		return nil
	}
	var boards map[time.Duration]map[string]S
	if !r.changed {
		boards = previous.boards
	} else if r.incremental {
		boards = make(map[time.Duration]map[string]S, len(r.windows))
		for i := range r.windows {
			w := &r.windows[i]
			groups := make(map[string]S, len(w.groups))
			for name, g := range w.groups {
				if g.dirty {
					g.top = r.snapshot(name, g.scores)
					g.dirty = false
				}
				groups[name] = g.top
			}
			boards[w.width] = groups
		}
	} else {
		boards = r.aggregateBoards()
	}
	r.current.Store(&generation[S]{end: end, boards: boards})
	r.changed = false
	return nil
}

// Floating-point subtraction cannot in general undo addition; neither can
// MAX be inverted. Re-aggregate these modes from the retained minute scores,
// in chronological order to keep floating-point grouping reproducible.
func (r *Store[T, S]) aggregateBoards() map[time.Duration]map[string]S {
	minutes := make([]int64, 0, len(r.buckets))
	for m := range r.buckets {
		if m < r.head {
			minutes = append(minutes, m)
		}
	}
	slices.Sort(minutes)
	boards := make(map[time.Duration]map[string]S, len(r.windows))
	for _, w := range r.windows {
		totals := make(bucket[T])
		first, _ := slices.BinarySearch(minutes, r.head-int64(w.width/time.Minute))
		for _, m := range minutes[first:] {
			for group, part := range r.buckets[m] {
				scores := totals[group]
				if scores == nil {
					scores = make(map[string]T)
					totals[group] = scores
				}
				for key, value := range part {
					score.Combine(scores, key, value, r.mode)
				}
			}
		}
		groups := make(map[string]S, len(totals))
		for name, scores := range totals {
			groups[name] = r.snapshot(name, scores)
		}
		boards[w.width] = groups
	}
	return boards
}
