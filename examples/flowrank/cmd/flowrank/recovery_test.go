package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

type snapshotFixture struct {
	rows []sample
	next cursors
}

func (f snapshotFixture) restore(_ context.Context, cut time.Time, apply func(sample) error) (cursors, error) {
	for _, s := range f.rows {
		if !s.At.Before(cut) {
			if err := apply(s); err != nil {
				return nil, err
			}
		}
	}
	next := cursors{}
	for p, n := range f.next {
		next[p] = n
	}
	return next, nil
}

type feedFixture struct {
	span bounds
	log  []message
}

func (f feedFixture) bounds(context.Context) (bounds, error) { return f.span, nil }
func (f feedFixture) stream(_ context.Context, _ cursors) <-chan delivery {
	out := make(chan delivery, len(f.log))
	for _, m := range f.log {
		out <- delivery{msg: m}
	}
	close(out)
	return out
}

func TestHandoffAndRestart(t *testing.T) {
	end := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	labels, err := chronorank.ParseMetadata([]byte(`{"protocol":"UDP","port":53}`))
	if err != nil {
		t.Fatal(err)
	}
	record := func(offset time.Duration, tenant string, value int64) sample {
		return flowSampleWithMetadata(t, end.Add(offset), tenant, "flow", value, 1, labels)
	}
	a := record(-50*time.Minute, "tenant", 11)
	b := record(-3*time.Minute, "tenant", 7)
	c := record(-2*time.Hour, "tenant", 13) // late after archive cut
	open := record(10*time.Second, "tenant", 100)
	old := record(-5*time.Hour, "tenant", 1000)
	other := record(-time.Minute, "other", 20)
	fences := bounds{0: {0, 4}, 1: {0, 2}}
	// Restart after the archive has independently caught up. Both cuts must
	// lead to the same four-hour board. Feed includes duplicate deliveries.
	cases := []struct {
		snapshot  snapshotFixture
		remaining []message
	}{
		{snapshotFixture{[]sample{a, open, old}, cursors{0: 1, 1: 2}}, []message{
			{0, 0, a}, {0, 1, b}, {0, 1, b}, {0, 2, c}, {0, 3, other},
		}},
		{snapshotFixture{[]sample{a, b, c, other, open, old}, cursors{0: 4, 1: 2}}, nil},
	}
	for i, tc := range cases {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			r := testRanker(t, "minute", nil, func() time.Time { return end })
			published := false
			err := recoverAndFollow(context.Background(), tc.snapshot, feedFixture{fences, tc.remaining}, r, 4*time.Hour, jsonProjection(t, "bytes"), func() time.Time { return end.Add(15 * time.Second) }, nil, func() {
				published = true
				v := r.View()
				for width, want := range map[time.Duration]int64{5 * time.Minute: 7, 15 * time.Minute: 7, time.Hour: 18, 4 * time.Hour: 31} {
					got, err := v.Top("tenant", width)
					if err != nil || got.Len() != 1 || got.At(0).Score != want || got.At(0).Metadata != labels {
						t.Fatalf("width %s: got %+v, %v; want %d", width, got.Entries(), err, want)
					}
					all, err := v.Top("", width)
					if err != nil || all.Len() != 1 || all.At(0).Key != "flow" || all.At(0).Score != want+20 || all.At(0).Metadata != labels {
						t.Fatalf("all-tenant width %s: got %+v, %v; want %d", width, all.Entries(), err, want+20)
					}
				}
			})
			if !published || err == nil {
				t.Fatalf("ready=%v terminal=%v", published, err)
			}
			// The archived observation from the open minute must survive.
			if err := r.Publish(end.Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
			s, err := r.View().Top("tenant", 4*time.Hour)
			if err != nil || s.At(0).Score != 131 {
				t.Fatalf("next minute: %+v, %v", s.Entries(), err)
			}
			all, err := r.View().Top("", 4*time.Hour)
			if err != nil || all.Len() != 1 || all.At(0).Score != 151 {
				t.Fatalf("all-tenant next minute: %+v, %v", all.Entries(), err)
			}
		})
	}
}

func TestGapOrExpiredCursorFailsBeforeReady(t *testing.T) {
	cases := []struct {
		span    bounds
		next    cursors
		records []message
	}{
		{bounds{0: {3, 5}}, cursors{0: 2}, nil},            // retention loss
		{bounds{0: {0, 2}, 1: {0, 0}}, cursors{0: 0}, nil}, // missing partition
		{bounds{0: {0, 3}}, cursors{0: 1}, []message{{partition: 0, offset: 2}}},
		{bounds{0: {0, 2}}, cursors{0: 3}, nil}, // topic truncation
	}
	for _, tc := range cases {
		err := follow(context.Background(), feedFixture{tc.span, tc.records}, tc.next, func(message) error { t.Fatal("applied a record after a gap"); return nil }, func() error { t.Fatal("served before catch-up"); return nil }, nil, nil)
		if err == nil {
			t.Fatal("expected failure")
		}
	}
}

func TestApplyFailureDoesNotAdvanceCursor(t *testing.T) {
	next := cursors{0: 10}
	unavailable := errors.New("archive unavailable")
	err := follow(context.Background(), feedFixture{bounds{0: {0, 11}}, []message{{partition: 0, offset: 10}}}, next, func(message) error { return unavailable }, func() error { t.Fatal("premature readiness"); return nil }, nil, nil)
	if !errors.Is(err, unavailable) || next[0] != 10 {
		t.Fatalf("err %v, cursor %v", err, next)
	}
}

type liveFeed struct {
	in  chan delivery
	end atomic.Int64
}

func (f *liveFeed) bounds(context.Context) (bounds, error) {
	return bounds{0: {0, f.end.Load()}}, nil
}

func (f *liveFeed) stream(context.Context, cursors) <-chan delivery { return f.in }

func TestLiveLateSamplePublishedAtNextBoundary(t *testing.T) {
	end := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	var clock atomic.Int64
	clock.Store(end.Add(25 * time.Second).Unix())
	now := func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
	archived := flowSample(t, end.Add(-time.Minute), "alpha", "flow", 8, 1)
	db := snapshotFixture{[]sample{archived}, cursors{0: 0}}
	src := &liveFeed{in: make(chan delivery)}
	tick := make(chan time.Time)
	ready := make(chan struct{})
	done := make(chan error, 1)
	r := testRanker(t, "minute", nil, now)
	projection := jsonProjection(t, "bytes")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		done <- recoverAndFollow(ctx, db, src, r, 4*time.Hour, projection, now, tick, func() { close(ready) })
	}()
	select {
	case <-ready:
	case err := <-done:
		t.Fatalf("recovery exited: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	before := r.View()
	src.end.Store(1)
	late := flowSample(t, end.Add(-2*time.Minute), "bravo", "flow", 7, 1)
	select {
	case src.in <- delivery{msg: message{0, 0, late}}:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	nextEnd := end.Add(time.Minute)
	clock.Store(nextEnd.Unix())
	select {
	case tick <- nextEnd:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// The worker handles a tick synchronously before its next cancellation check.
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown: %v", err)
	}
	old, err := before.Top("", 5*time.Minute)
	if err != nil || !before.AsOf().Equal(end) || old.Len() != 1 || old.At(0).Score != 8 {
		t.Fatalf("prior view %s: %+v, %v", before.AsOf(), old.Entries(), err)
	}
	after := r.View()
	if !after.AsOf().Equal(nextEnd) {
		t.Fatalf("published end %s; want %s", after.AsOf(), nextEnd)
	}
	for group, want := range map[string]int64{"alpha": 8, "bravo": 7, "": 15} {
		got, err := after.Top(group, 5*time.Minute)
		if err != nil || got.Len() != 1 || got.At(0).Score != want {
			t.Fatalf("group %q: %+v, %v; want %d", group, got.Entries(), err, want)
		}
	}
}

func flowSample(t *testing.T, at time.Time, tenant, flow string, bytes, packets int64) sample {
	t.Helper()
	return flowSampleWithMetadata(t, at, tenant, flow, bytes, packets, chronorank.Metadata{})
}

func flowSampleWithMetadata(t *testing.T, at time.Time, tenant, flow string, bytes, packets int64, labels chronorank.Metadata) sample {
	t.Helper()
	fields := map[string]any{"tenant": tenant, "at": at, "flow": flow, "bytes": bytes, "counters": map[string]int64{"packets": packets}}
	if labels != (chronorank.Metadata{}) {
		fields["metadata"] = labels
	}
	payload, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	return sample{At: at, Tenant: tenant, Flow: flow, Metadata: labels, format: "json", payload: payload}
}

func testRanker(t *testing.T, engine string, periods []time.Duration, now func() time.Time) workerRanker {
	t.Helper()
	r, closeRanker, err := newWorkerRanker(engine, 4*time.Hour, periods, now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeRanker)
	return r
}

func jsonProjection(t *testing.T, field string) scoreProjection {
	t.Helper()
	p, err := newProjection("json", field, "", "")
	if err != nil {
		t.Fatal(err)
	}
	return p
}
