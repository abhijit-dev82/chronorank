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
	// MillisecondPrecision retains per-key observations for exact partial-minute
	// Range, Lookup and Coverage queries. It increases memory with event volume.
	MillisecondPrecision bool
	// CollectStats records aggregate state and ingestion counters at each publication.
	CollectStats bool
	Retention    time.Duration
	Windows      []time.Duration
	MaxK         int
	Mode         Mode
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
	view minute.View[T, Snapshot[T]]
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
// minute boundaries. Construct it with NewMinuteRanker. Writers serialize while applying batches.
// Publication captures one cut and ranks it while subsequent writes proceed.
// It has no background workers. A MinuteRanker must never be copied.
type MinuteRanker[T Score] struct {
	store minute.Store[T, Snapshot[T]]
}

// NewMinuteRanker returns an empty ranker. An explicitly supplied window
// list must contain distinct positive minute multiples no wider than retention.
func NewMinuteRanker[T Score](cfg MinuteConfig) (*MinuteRanker[T], error) {
	r := new(MinuteRanker[T])
	err := r.store.Init(minute.Config{
		MillisecondPrecision: cfg.MillisecondPrecision, CollectStats: cfg.CollectStats,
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

// ErrUnpublished identifies a range read before the first publication.
// ErrIncomplete indicates that the caller has not certified source coverage
// through the requested interval's exclusive end.
var (
	ErrUnpublished = minute.ErrUnpublished
	ErrIncomplete  = minute.ErrIncomplete
)

// Revision identifies a publication within this ranker. The initial view has
// revision zero. Advancing the end, publishing late updates, or changing the
// watermark creates a new revision. Republishing an unchanged cut is a no-op.
func (v MinuteView[T]) Revision() uint64 { return v.view.Revision() }

// Watermark returns the caller's UTC event-time completeness claim, if known.
func (v MinuteView[T]) Watermark() (time.Time, bool) { return v.view.Watermark() }

// Coverage checks whether [start,end) is retained and the source watermark
// reaches end. A complete interval can have zero observations. The endpoints
// must fall on minute boundaries, or millisecond boundaries when enabled.
// Range and Lookup read observed data;
// use Coverage on the same pinned view if the result must be complete.
func (v MinuteView[T]) Coverage(start, end time.Time) error { return v.view.Coverage(start, end) }

// PublishWithWatermark publishes with a source-supplied event-time completeness
// claim. The claim can lag or lead end; it never extends the retained cut.
// A zero watermark clears the claim. Publish preserves the last claim.
// Pin View once when related reads must use the same scores and watermark.
func (r *MinuteRanker[T]) PublishWithWatermark(end, watermark time.Time) error {
	return r.store.PublishWithWatermark(end, watermark)
}

// Range returns up to MaxK observed keys in the retained half-open interval
// [start,end). Endpoints must be minute-aligned, or millisecond-aligned with
// MillisecondPrecision enabled. Sub-millisecond events belong to their
// containing millisecond. An empty
// interval or group returns an empty snapshot. Reversed or unaligned bounds
// return ErrPeriod, a start before retention returns ErrExpired, and an end
// after AsOf returns ErrFuture. Before the first publication it returns
// ErrUnpublished. Use Coverage to require source completeness.
//
// Configured trailing windows reuse cached leaderboards. Other intervals fold
// per-key minute aggregates in chronological order before selecting Top-K.
// Partial minutes fold matching observations per key in ingestion order.
// Float sums use native IEEE 754 rounding per minute and then across
// minutes. Integer sums use Go's int64 overflow semantics.
func (v MinuteView[T]) Range(group string, start, end time.Time) (Snapshot[T], error) {
	return v.view.Range(group, start, end)
}

// Lookup returns one key's exact score and immutable metadata over [start,end),
// including keys below MaxK. found distinguishes an observed zero from an
// absent key. Range, Lookup, and Coverage use the same retention and boundary
// checks. Lookup requires no allocation and examines only the requested key.
func (v MinuteView[T]) Lookup(group, key string, start, end time.Time) (entry RankEntry[T], found bool, err error) {
	value, attr, found, err := v.view.Lookup(group, key, start, end)
	if found {
		entry = RankEntry[T]{Key: key, Score: value, Metadata: attr}
	}
	return entry, found, err
}
