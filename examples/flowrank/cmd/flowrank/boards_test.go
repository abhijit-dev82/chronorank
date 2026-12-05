package main

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

func TestRingWorkerMatchesMinuteBoards(t *testing.T) {
	const retention = 30 * time.Minute
	end := time.Date(2026, 5, 1, 10, 22, 0, 0, time.UTC)
	periods := []time.Duration{5 * time.Minute, 15 * time.Minute, retention}
	clock := func() time.Time { return end.Add(13 * time.Second) }
	rank, closeRings, err := newWorkerRanker("rings", retention, periods, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeRings)
	minute, _, err := newWorkerRanker("minute", retention, periods, clock)
	if err != nil {
		t.Fatal(err)
	}
	both := []workerRanker{rank, minute}
	events := []chronorank.WindowEvent[int64]{
		{At: end.Add(-retention), Group: "a", Key: "old", Score: 10},
		{At: end.Add(-17 * time.Minute), Group: "b", Key: "cold", Score: 3},
		{At: end.Add(-5 * time.Minute), Group: "a", Key: "hot", Score: 4},
		{At: end.Add(-1), Group: "a", Key: "hot", Score: 5},
		{At: end.Add(12 * time.Second), Group: "a", Key: "open", Score: 11},
	}
	for _, r := range both {
		if n, err := r.WriteBatch(events); err != nil || n != len(events) {
			t.Fatalf("write = %d, %v", n, err)
		}
		if err := r.Publish(end); err != nil {
			t.Fatal(err)
		}
	}
	rings := rank.(*ringBoards)
	raw := rings.groups["a"].engine
	for _, width := range periods {
		if _, err := raw.Aligned(end, width); err != nil {
			t.Fatalf("missing physical %s ring: %v", width, err)
		}
	}
	compare := func() {
		t.Helper()
		for _, group := range []string{"a", "b", "unknown"} {
			for _, width := range periods {
				got, err := rank.View().Top(group, width)
				want, wantErr := minute.View().Top(group, width)
				if err != nil || wantErr != nil || !slices.Equal(got.Entries(), want.Entries()) {
					t.Fatalf("group=%s width=%s: rings=%v (%v) minute=%v (%v)", group, width, got.Entries(), err, want.Entries(), wantErr)
				}
			}
		}
	}
	compare()
	held := rank.View()
	for _, r := range both {
		late := chronorank.WindowEvent[int64]{At: end.Add(-5 * time.Minute), Group: "a", Key: "hot", Score: 7}
		if _, err := r.WriteBatch([]chronorank.WindowEvent[int64]{late}); err != nil {
			t.Fatal(err)
		}
		// Republish the same minute for late data, then advance across a
		// period boundary to test cached and boundary-clipped ring reads.
		if err := r.Publish(end); err != nil {
			t.Fatal(err)
		}
	}
	compare()
	for _, r := range both {
		if err := r.Publish(end.Add(8 * time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	compare()
	if err := raw.Write(chronorank.Event[int64]{At: end.Add(8*time.Minute + time.Second)}); !errors.Is(err, chronorank.ErrFuture) {
		t.Fatalf("watermark escaped UTC minute boundary: %v", err)
	}
	if got, _ := held.Top("a", 5*time.Minute); got.Len() != 1 || got.At(0).Score != 9 {
		t.Fatalf("old snapshot after late writes: %v", got.Entries())
	}
	if err := rank.Publish(end.Add(retention + time.Minute)); err != nil {
		t.Fatal(err)
	}
	if len(rings.groups) != 0 || !errors.Is(raw.Flush(), chronorank.ErrClosed) {
		t.Fatal("idle group engines must be stopped after their last retained minute")
	}
	if got, _ := held.Top("a", retention); got.Len() != 2 || got.At(0).Score != 10 {
		t.Fatalf("held view after eviction: %v", got.Entries())
	}
}

func TestRingWorkerSetupAndBounds(t *testing.T) {
	end := time.Unix(0, 0).UTC()
	now := func() time.Time { return end }
	r, closeRanker, err := newWorkerRanker("rings", 4*time.Hour, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	defer closeRanker()
	for _, width := range []time.Duration{5 * time.Minute, 15 * time.Minute, time.Hour, 4 * time.Hour} {
		if _, err := r.View().Top("", width); err != nil {
			t.Fatalf("default width %s: %v", width, err)
		}
	}
	if _, err := r.View().Top("", 30*time.Minute); !errors.Is(err, chronorank.ErrPeriod) {
		t.Fatalf("unknown width: %v", err)
	}
	if _, _, err := newWorkerRanker("rings", time.Hour, []time.Duration{time.Hour, time.Minute}, now); !errors.Is(err, chronorank.ErrPeriod) {
		t.Fatalf("invalid hierarchy: %v", err)
	}
	if err := r.Publish(end.Add(time.Second)); !errors.Is(err, chronorank.ErrPeriod) {
		t.Fatalf("fractional minute: %v", err)
	}
	if n, err := r.WriteBatch([]chronorank.WindowEvent[int64]{
		{At: end, Group: "a", Key: "k", Score: 1},
		{At: end.Add(-4*time.Hour - 1), Group: "expired", Key: "k", Score: 2},
	}); n != 1 || !errors.Is(err, chronorank.ErrExpired) {
		t.Fatalf("batch prefix = %d, %v", n, err)
	}
	if err := r.Publish(end.Add(-time.Minute)); !errors.Is(err, chronorank.ErrExpired) {
		t.Fatalf("time regression: %v", err)
	}
	closeRanker()
	if _, err := r.WriteBatch(nil); !errors.Is(err, chronorank.ErrClosed) {
		t.Fatalf("write after close: %v", err)
	}
}

func TestRingWorkerReadersPinAllGroups(t *testing.T) {
	end := time.Unix(0, 0).UTC()
	r, stop, err := newWorkerRanker("rings", time.Hour, []time.Duration{5 * time.Minute}, func() time.Time { return end })
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	batch := []chronorank.WindowEvent[int64]{
		{At: end.Add(-time.Second), Group: "a", Key: "flow", Score: 1},
		{At: end.Add(-time.Second), Group: "", Key: "flow", Score: 1},
	}
	var readers sync.WaitGroup
	defer readers.Wait()
	done := make(chan struct{})
	defer close(done)
	for i := 0; i < 2; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				view := r.View()
				tenant, errT := view.Top("a", 5*time.Minute)
				allTenants, errAll := view.Top("", 5*time.Minute)
				if errT != nil || errAll != nil || !slices.Equal(tenant.Entries(), allTenants.Entries()) {
					t.Errorf("inconsistent publication: tenant=%v allTenants=%v", tenant.Entries(), allTenants.Entries())
					return
				}
			}
		}()
	}
	for i := 0; i < 40; i++ {
		if _, err := r.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		if err := r.Publish(end); err != nil {
			t.Fatal(err)
		}
	}
}
