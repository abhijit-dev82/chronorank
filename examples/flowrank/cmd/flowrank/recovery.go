package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

// One normalized observation occupies one Kafka offset. Event time, flow
// identity, and sampling weight are fixed by the collector before archival.
type sample struct {
	At        time.Time           `json:"at"`
	Tenant    string              `json:"tenant"`
	Flow      string              `json:"flow"`
	Metadata  chronorank.Metadata `json:"metadata"`
	partition int                 // source partition from Kafka or the SQL archive
	format    string
	payload   []byte
}

// The example archive stores UTC nanoseconds in a PostgreSQL bigint.
func fitsArchiveTime(t time.Time) bool { return time.Unix(0, t.UnixNano()).Equal(t) }

func (s sample) validate() error {
	if !fitsArchiveTime(s.At) {
		return errors.New("event time exceeds archive nanosecond range")
	}
	if s.payload == nil {
		return errors.New("metric payload is null")
	}
	if s.At.IsZero() || s.Tenant == "" || s.Flow == "" || (s.format != "json" && s.format != "protobuf") {
		return errors.New("invalid normalized flow sample")
	}
	return nil
}

type message struct {
	partition int
	offset    int64
	sample    sample
}

type cursors map[int]int64
type span struct{ first, end int64 }
type bounds map[int]span

func (b bounds) check(next cursors) error {
	if len(b) == 0 || len(b) != len(next) {
		return errors.New("Kafka partitions and archived cursors differ")
	}
	for p, r := range b {
		n, ok := next[p]
		if !ok || n < r.first || n > r.end {
			return fmt.Errorf("partition %d: cursor %d (present=%t), available offsets [%d,%d]", p, n, ok, r.first, r.end)
		}
	}
	return nil
}

func (b bounds) reached(next cursors) bool {
	for p, r := range b {
		if next[p] < r.end {
			return false
		}
	}
	return true
}

type delivery struct {
	msg message
	err error
}
type source interface {
	bounds(context.Context) (bounds, error)
	stream(context.Context, cursors) <-chan delivery
}

type archive interface {
	restore(context.Context, time.Time, func(sample) error) (cursors, error)
}

func untilNextMinute(now time.Time) time.Duration {
	return now.UTC().Truncate(time.Minute).Add(time.Minute).Sub(now)
}

// follow checks the DB cut against the retained log before consuming. The
// feed contract is one contiguous nontransactional, uncompacted data stream
// per partition. Stop on a gap, including a client reset past an expired offset.
func follow(ctx context.Context, src source, next cursors, apply func(message) error, onReady func() error, tick <-chan time.Time, onTick func() error) error {
	fence, err := src.bounds(ctx)
	if err != nil {
		return err
	}
	if err = fence.check(next); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Workers can start at different times. Recalculate the next UTC
	// boundary after each tick so they all target the same exclusive end.
	var timer *time.Timer
	if tick == nil {
		timer = time.NewTimer(untilNextMinute(time.Now()))
		defer timer.Stop()
		tick = timer.C
	}
	in := src.stream(ctx, next)
	for {
		if onReady != nil && fence.reached(next) {
			if err := onReady(); err != nil {
				return err
			}
			onReady = nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick:
			if timer != nil {
				timer.Reset(untilNextMinute(time.Now()))
			}
			nowBounds, err := src.bounds(ctx)
			if err != nil {
				return err
			}
			if err = nowBounds.check(next); err != nil {
				return err
			}
			if onReady == nil && onTick != nil {
				if err := onTick(); err != nil {
					return err
				}
			}
		case d, ok := <-in:
			if !ok {
				if err := ctx.Err(); err != nil {
					return err
				}
				return errors.New("Kafka reader stopped")
			}
			if d.err != nil {
				return d.err
			}
			m := d.msg
			n, ok := next[m.partition]
			if !ok || m.offset > n {
				return fmt.Errorf("unexpected partition or offset gap: partition %d, expected %d, received %d", m.partition, n, m.offset)
			}
			if m.offset < n {
				continue
			} // redelivery of an already applied record
			if err := apply(m); err != nil {
				return fmt.Errorf("partition %d offset %d: %w", m.partition, m.offset, err)
			}
			next[m.partition] = m.offset + 1
		}
	}
}

// recoverAndFollow keeps the reader offscreen during both the SQL scan and
// catch-up to the broker's exclusive end offsets captured after that scan.
func recoverAndFollow(ctx context.Context, a archive, src source, rank workerRanker, retention time.Duration, projection scoreProjection, now func() time.Time, tick <-chan time.Time, ready func()) error {
	return recoverAndFollowOwned(ctx, a, src, rank, retention, projection, now, tick, ready, nil)
}

func recoverAndFollowOwned(ctx context.Context, a archive, src source, rank workerRanker, retention time.Duration, projection scoreProjection, now func() time.Time, tick <-chan time.Time, ready func(), binding *workerOwnership) error {
	end := now().UTC().Truncate(time.Minute)
	if err := rank.Publish(end); err != nil {
		return err
	}
	apply := func(s sample) error {
		if err := s.validate(); err != nil {
			return err
		}
		take, err := binding.admit(s)
		if err != nil || !take {
			return err
		}
		clock := now().UTC()
		if s.At.After(clock) {
			return fmt.Errorf("sample %s ahead of service clock %s", s.At, clock)
		}
		if s.At.Before(clock.Truncate(time.Minute).Add(-retention)) {
			return nil
		}
		value, err := projection.score(s)
		if err != nil {
			return err
		}
		// Each topic belongs to one scope. The empty group is reserved for
		// totals across its tenants, including flows shared by several tenants.
		// Check this wider identity first so a conflicting sample is rejected
		// before it can contribute to a tenant board.
		_, err = rank.WriteBatch([]chronorank.WindowEvent[int64]{
			{At: s.At, Group: "", Key: s.Flow, Score: value, Metadata: s.Metadata},
			{At: s.At, Group: s.Tenant, Key: s.Flow, Score: value, Metadata: s.Metadata},
		})
		return err
	}
	// The snapshot includes observations in the open minute as well.
	next, err := a.restore(ctx, end.Add(-retention), apply)
	if err != nil {
		return err
	}
	publish := func() error {
		if err := rank.Publish(now().UTC().Truncate(time.Minute)); err != nil {
			return err
		}
		return binding.progress(ctx, next)
	}
	return follow(ctx, binding.source(src), next, func(m message) error { m.sample.partition = m.partition; return apply(m.sample) }, func() error {
		if err := publish(); err != nil {
			return err
		}
		ready()
		return nil
	}, tick, publish)
}
