package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank"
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
	a := sample{end.Add(-50 * time.Minute), "tenant", "flow", 11}
	b := sample{end.Add(-3 * time.Minute), "tenant", "flow", 7}
	c := sample{end.Add(-2 * time.Hour), "tenant", "flow", 13} // late after archive cut
	open := sample{end.Add(10 * time.Second), "tenant", "flow", 100}
	old := sample{end.Add(-5 * time.Hour), "tenant", "flow", 1000}
	other := sample{end.Add(-time.Minute), "other", "flow", 20}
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
			r, err := chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{})
			if err != nil {
				t.Fatal(err)
			}
			published := false
			err = recoverAndFollow(context.Background(), tc.snapshot, feedFixture{fences, tc.remaining}, r, 4*time.Hour, func() time.Time { return end.Add(15 * time.Second) }, nil, func() {
				published = true
				v := r.View()
				for width, want := range map[time.Duration]int64{5 * time.Minute: 7, 15 * time.Minute: 7, time.Hour: 18, 4 * time.Hour: 31} {
					got, err := v.Top("tenant", width)
					if err != nil || got.Len() != 1 || got.At(0).Score != want {
						t.Fatalf("width %s: got %+v, %v; want %d", width, got.Entries(), err, want)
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
