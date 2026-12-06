package chronorank

import (
	"time"

	"github.com/abhijit-dev82/chronorank/internal/minute"
	"github.com/abhijit-dev82/chronorank/internal/score"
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
// Group and Key are opaque strings. Metadata is optional and must be the same
// on all retained observations of a given (Group, Key), including late writes.
type WindowEvent[T Score] struct {
	At       time.Time
	Group    string
	Key      string
	Score    T
	Metadata Metadata
}

// MinuteView pins an immutable generation of completed-window rankings.
type MinuteView[T Score] struct {
	view minute.View[Snapshot[T]]
}

// AsOf is the exclusive end of all boards in this view, or zero before the
// first publication.
func (v MinuteView[T]) AsOf() time.Time { return v.view.AsOf() }

// Top returns the published ranking for [AsOf()-width, AsOf()). An unknown
// group has an empty ranking. An unconfigured width returns ErrPeriod.
// Lookup and indexing the result require no locks, retries, or allocations.
func (v MinuteView[T]) Top(group string, width time.Duration) (Snapshot[T], error) {
	return v.view.Top(group, width)
}

// MinuteRanker is a multi-group ranker for trailing windows ending on UTC
// minute boundaries. Construct it with NewMinuteRanker. Concurrent writers
// and publishers are serialized; readers access one atomically published view.
// It has no background workers. A MinuteRanker must never be copied.
type MinuteRanker[T Score] struct {
	store minute.Store[T, Snapshot[T]]
}

// NewMinuteRanker returns an empty ranker. An explicitly supplied window
// list must contain distinct positive minute multiples no wider than retention.
func NewMinuteRanker[T Score](cfg MinuteConfig) (*MinuteRanker[T], error) {
	r := new(MinuteRanker[T])
	err := r.store.Init(minute.Config{
		Retention: cfg.Retention, Windows: cfg.Windows, MaxK: cfg.MaxK, Mode: score.Mode(cfg.Mode),
	}, topKWithMetadata[T])
	if err != nil {
		return nil, err
	}
	return r, nil
}

// View returns the newest complete publication. A held view remains valid
// across writes and subsequent publication and eviction.
func (r *MinuteRanker[T]) View() MinuteView[T] { return MinuteView[T]{r.store.View()} }

// WriteBatch processes events in order and returns the accepted prefix on
// error. Events are visible after Publish. Event time drives retention: the
// head is the later of the newest accepted event's minute and the last
// published end. Events in [head-retention, head+1m) remain admissible and
// newer events advance the head. The caller should validate its source clock
// before submitting future-dated events. Input scores must be finite.
func (r *MinuteRanker[T]) WriteBatch(events []WindowEvent[T]) (int, error) {
	return minute.WriteBatch(&r.store, events)
}

// Publish atomically replaces all boards with [end-width,end) rankings. The
// exclusive end must be a UTC minute boundary at or beyond the head. Passing
// the same end again publishes late arrivals. ErrExpired indicates that end
// precedes the head. A rejected publication leaves all state unchanged.
func (r *MinuteRanker[T]) Publish(end time.Time) error { return r.store.Publish(end) }
