package main

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

type workerView interface {
	AsOf() time.Time
	Top(string, time.Duration) (chronorank.Snapshot[int64], error)
}

type workerRanker interface {
	WriteBatch([]chronorank.WindowEvent[int64]) (int, error)
	Publish(time.Time) error
	View() workerView
}

type minuteBoards struct {
	*chronorank.MinuteRanker[int64]
}

func (b minuteBoards) View() workerView { return b.MinuteRanker.View() }

func newWorkerRanker(engine string, retention time.Duration, periods []time.Duration, now func() time.Time) (workerRanker, func(), error) {
	if retention < time.Minute || retention%time.Minute != 0 {
		return nil, nil, fmt.Errorf("%w: retention must be a positive whole number of minutes", chronorank.ErrPeriod)
	}
	switch engine {
	case "minute":
		r, err := chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{
			Retention: retention, Windows: periods, MaxK: rankapi.MaxK,
		})
		if err != nil {
			return nil, nil, err
		}
		return minuteBoards{r}, func() {}, nil
	case "rings":
		// Both service backends offer the same default trailing windows.
		if len(periods) == 0 {
			periods = nil
			for _, width := range []time.Duration{5 * time.Minute, 15 * time.Minute, time.Hour} {
				if width < retention {
					periods = append(periods, width)
				}
			}
			periods = append(periods, retention)
		}
		r := &ringBoards{groups: make(map[string]*ringGroup)}
		r.clock.Store(now().UTC().Truncate(time.Minute).Unix())
		r.cfg = chronorank.Config{
			Retention: retention, Periods: slices.Clone(periods), MaxK: rankapi.MaxK,
			ManualFlush: true, Now: r.now,
		}
		// Construct the all-tenant engine now so invalid periods fail at startup,
		// including on a shard without any observations.
		if _, err := r.group(""); err != nil {
			return nil, nil, err
		}
		widths := make(map[time.Duration]struct{}, len(periods))
		for _, width := range periods {
			widths[width] = struct{}{}
		}
		r.current.Store(&ringBoardView{widths: widths})
		return r, r.close, nil
	default:
		return nil, nil, fmt.Errorf("unknown ranking engine %q (choose minute or rings)", engine)
	}
}

type ringGroup struct {
	engine *chronorank.Engine[int64]
	latest time.Time
}

// Only the writer and publisher hold mu. The per-group engines read a
// logical clock controlled by those two operations. A reader pins the
// generation containing all groups with a single atomic load.
type ringBoards struct {
	mu      sync.Mutex
	clock   atomic.Int64 // whole Unix seconds, always a minute boundary
	cfg     chronorank.Config
	groups  map[string]*ringGroup
	current atomic.Pointer[ringBoardView]
}

func (r *ringBoards) now() time.Time { return time.Unix(r.clock.Load(), 0).UTC() }

func (r *ringBoards) group(name string) (*ringGroup, error) {
	if g := r.groups[name]; g != nil {
		return g, nil
	}
	engine, err := chronorank.New[int64](r.cfg)
	if err != nil {
		return nil, err
	}
	g := &ringGroup{engine: engine}
	r.groups[name] = g
	return g, nil
}

func (r *ringBoards) WriteBatch(batch []chronorank.WindowEvent[int64]) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.groups == nil {
		return 0, chronorank.ErrClosed
	}
	for i, event := range batch {
		// All HTTP windows end at whole minutes. Assign observations in the
		// open minute to its inclusive start so [end-width,end) excludes them
		// without advancing the watermark beyond the oldest retained minute.
		at := event.At.UTC().Truncate(time.Minute)
		head := r.now()
		if at.Before(head.Add(-r.cfg.Retention)) {
			return i, chronorank.ErrExpired
		}
		if at.After(head) {
			r.clock.Store(at.Unix())
		}
		g, err := r.group(event.Group)
		if err != nil {
			return i, err
		}
		if err := g.engine.Write(chronorank.Event[int64]{At: at, Key: event.Key, Score: event.Score, Metadata: event.Metadata}); err != nil {
			return i, err
		}
		if at.After(g.latest) {
			g.latest = at
		}
	}
	return len(batch), nil
}

type ringBoardView struct {
	end    time.Time
	widths map[time.Duration]struct{}
	groups map[string]chronorank.View[int64]
}

func (v *ringBoardView) AsOf() time.Time { return v.end }

func (v *ringBoardView) Top(group string, width time.Duration) (chronorank.Snapshot[int64], error) {
	if _, ok := v.widths[width]; !ok {
		return chronorank.Snapshot[int64]{}, chronorank.ErrPeriod
	}
	if g, ok := v.groups[group]; ok {
		return g.Rolling(v.end, width)
	}
	return chronorank.Snapshot[int64]{}, nil
}

func (r *ringBoards) View() workerView { return r.current.Load() }

func (r *ringBoards) Publish(end time.Time) error {
	end = end.UTC()
	if !end.Equal(end.Truncate(time.Minute)) {
		return chronorank.ErrPeriod
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.groups == nil {
		return chronorank.ErrClosed
	}
	if end.Before(r.now()) {
		return chronorank.ErrExpired
	}
	r.clock.Store(end.Unix())
	next := &ringBoardView{
		end: end, widths: r.current.Load().widths, groups: make(map[string]chronorank.View[int64]),
	}
	cutoff := end.Add(-r.cfg.Retention)
	for name, group := range r.groups {
		if group.latest.Before(cutoff) {
			group.engine.Close()
			delete(r.groups, name)
			continue
		}
		if err := group.engine.Flush(); err != nil {
			return err
		}
		next.groups[name] = group.engine.View()
	}
	r.current.Store(next)
	return nil
}

func (r *ringBoards) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, group := range r.groups {
		group.engine.Close()
	}
	r.groups = nil
}
