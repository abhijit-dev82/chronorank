package chronorank

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A tick can run concurrently with the test goroutine advancing this clock.
type testClock struct{ nanos atomic.Int64 }

func newTestClock(t time.Time) *testClock {
	c := new(testClock)
	c.set(t)
	return c
}

func (c *testClock) now() time.Time  { return time.Unix(0, c.nanos.Load()).UTC() }
func (c *testClock) set(t time.Time) { c.nanos.Store(t.UnixNano()) }

func openEngine[T Score](t testing.TB, clock *testClock, cfg Config) *Engine[T] {
	t.Helper()
	cfg.Now = clock.now
	if cfg.FlushInterval == 0 {
		cfg.FlushInterval = time.Hour
	}
	e, err := New[T](cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	return e
}

func writeAll[T Score](t testing.TB, e *Engine[T], events ...Event[T]) {
	t.Helper()
	if n, err := e.WriteBatch(events); err != nil || n != len(events) {
		t.Fatalf("WriteBatch accepted %d/%d, error %v", n, len(events), err)
	}
}

func mustFlush[T Score](t testing.TB, e *Engine[T]) {
	t.Helper()
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
}

func checkRank[T Score](t testing.TB, s Snapshot[T], want ...RankEntry[T]) {
	t.Helper()
	if got := s.Entries(); !slices.Equal(got, want) {
		t.Fatalf("rank = %v, want %v", got, want)
	}
}

func TestRingWrapAndLateBoundary(t *testing.T) {
	// The current and oldest partially live bucket have the same ring index
	// at every resolution. Both arrival orders must preserve both generations.
	for _, newestFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("newestFirst=%t", newestFirst), func(t *testing.T) {
			now := time.Date(2026, 2, 2, 12, 7, 1, 123, time.UTC)
			clock := newTestClock(now)
			e := openEngine[int64](t, clock, Config{MaxK: 10})
			cutoff := now.Add(-24 * time.Hour)
			events := []Event[int64]{
				{At: cutoff, Key: "old", Score: 2},
				{At: cutoff.Add(time.Second), Key: "old", Score: 3},
				{At: now.Add(-time.Second), Key: "new", Score: 7},
				{At: now, Key: "at-end", Score: 11},
			}
			if newestFirst {
				slices.Reverse(events)
			}
			writeAll(t, e, events...)
			if err := e.Write(Event[int64]{At: cutoff.Add(-1), Key: "expired", Score: 100}); !errors.Is(err, ErrExpired) {
				t.Fatalf("before cutoff: got %v", err)
			}
			if err := e.Write(Event[int64]{At: now.Add(1), Key: "future", Score: 100}); !errors.Is(err, ErrFuture) {
				t.Fatalf("after now: got %v", err)
			}
			mustFlush(t, e)
			day, err := e.Rolling(now, 24*time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			checkRank(t, day, RankEntry[int64]{Key: "new", Score: 7}, RankEntry[int64]{Key: "old", Score: 5})
			for _, period := range []time.Duration{15 * time.Minute, time.Hour, 6 * time.Hour, 24 * time.Hour} {
				current, err := e.Aligned(now, period)
				if err != nil {
					t.Fatal(err)
				}
				checkRank(t, current, RankEntry[int64]{Key: "at-end", Score: 11}, RankEntry[int64]{Key: "new", Score: 7})
				if _, err := e.Aligned(cutoff, period); !errors.Is(err, ErrExpired) {
					t.Errorf("%s partially expired aligned bucket: got %v", period, err)
				}
			}

			// Advancing inside the fringe bucket expires its first event only.
			clock.set(now.Add(1))
			mustFlush(t, e)
			day, err = e.Rolling(clock.now(), 24*time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			checkRank(t, day, RankEntry[int64]{Key: "at-end", Score: 11}, RankEntry[int64]{Key: "new", Score: 7}, RankEntry[int64]{Key: "old", Score: 3})
		})
	}
}

func TestIdleEvictionAndSnapshotLifetime(t *testing.T) {
	now := time.Date(2026, 2, 2, 12, 7, 0, 0, time.UTC)
	clock := newTestClock(now)
	e := openEngine[int64](t, clock, Config{MaxK: 4})
	writeAll(t, e, Event[int64]{At: now, Key: "old", Score: 8})
	mustFlush(t, e)
	oldView := e.View()
	if oldView != e.View() {
		t.Fatal("views of the same published generation must compare equal")
	}
	held, err := oldView.Aligned(now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	held.Entries()[0].Score = -100 // public copies do not alias the view
	clock.set(now.Add(7 * 24 * time.Hour))
	mustFlush(t, e)
	for _, period := range []time.Duration{15 * time.Minute, time.Hour, 6 * time.Hour, 24 * time.Hour} {
		s, err := e.Aligned(clock.now(), period)
		if err != nil {
			t.Fatal(err)
		}
		checkRank(t, s)
	}
	if _, err := e.Rolling(now, time.Hour); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired rolling query: %v", err)
	}
	writeAll(t, e, Event[int64]{At: clock.now(), Key: "fresh", Score: 1})
	mustFlush(t, e)
	checkRank(t, held, RankEntry[int64]{Key: "old", Score: 8})
	if !oldView.AsOf().Equal(now) {
		t.Fatalf("held watermark = %v, want %v", oldView.AsOf(), now)
	}
	historical, err := oldView.Aligned(now, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, historical, RankEntry[int64]{Key: "old", Score: 8})
}

// A pinned generation can share a partially filled page with a writer. Its
// visible prefix must stay fixed when more records and pages are appended.
func TestRollingViewRetainsEventPrefix(t *testing.T) {
	now := time.Date(2026, 4, 1, 12, 7, 0, 0, time.UTC)
	e := openEngine[int64](t, newTestClock(now), Config{})
	events := make([]Event[int64], 1025)
	for i := range events {
		events[i] = Event[int64]{At: now.Add(-1), Key: "k", Score: 1}
	}
	const first = 257
	writeAll(t, e, events[:first]...)
	mustFlush(t, e)
	held := e.View()
	writeAll(t, e, events[first:]...)
	mustFlush(t, e)
	for _, tc := range []struct {
		view View[int64]
		want int64
	}{{held, first}, {e.View(), int64(len(events))}} {
		got, err := tc.view.Rolling(now, 5*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		checkRank(t, got, RankEntry[int64]{Key: "k", Score: tc.want})
	}
}

func TestRollingAlignedDayAtMidnight(t *testing.T) {
	now := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	e := openEngine[float64](t, newTestClock(now), Config{})
	var writer Writer[float64] = e
	var reader LocklessReader[float64] = e
	yesterday := now.Add(-Horizon)
	// The two midnights collide even in the single-slot day ring.
	events := []Event[float64]{
		{At: now, Key: "today", Score: 100},
		{At: yesterday, Key: "yesterday", Score: 1.5},
		{At: now.Add(-time.Nanosecond), Key: "yesterday", Score: -0.25},
	}
	if n, err := writer.WriteBatch(events); n != len(events) || err != nil {
		t.Fatalf("WriteBatch = %d, %v", n, err)
	}
	got, err := reader.Rolling(now, Horizon)
	if err != nil || got.Len() != 0 {
		t.Fatalf("unpublished daily rank = %v, %v", got.Entries(), err)
	}
	mustFlush(t, e)
	reader = e.View()
	day, err := reader.Aligned(yesterday, Horizon)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, day, RankEntry[float64]{Key: "yesterday", Score: 1.25})
	day, err = reader.Rolling(now, Horizon)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, day, RankEntry[float64]{Key: "yesterday", Score: 1.25})
	if _, err := reader.Aligned(now.Add(1), Horizon); !errors.Is(err, ErrFuture) {
		t.Fatalf("future bucket lookup = %v", err)
	}
}

func TestConfigurableRawRetention(t *testing.T) {
	now := time.Date(2026, 4, 1, 12, 7, 0, 0, time.UTC)
	const retention = 4 * time.Hour
	clock := newTestClock(now)
	e := openEngine[int64](t, clock, Config{Retention: retention})
	for _, since := range []time.Duration{retention, 2 * time.Hour, time.Second} {
		if err := e.Write(Event[int64]{At: now.Add(-since), Key: "k", Score: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Write(Event[int64]{At: now.Add(-retention - 1)}); !errors.Is(err, ErrExpired) {
		t.Fatalf("event before cutoff: %v", err)
	}
	mustFlush(t, e)
	old := e.View()
	s, err := old.Rolling(now, retention)
	if err != nil || s.Len() != 1 || s.At(0).Score != 3 {
		t.Fatalf("fringe: %v %v", s.Entries(), err)
	}
	if _, err := old.Rolling(now, retention+1); !errors.Is(err, ErrPeriod) {
		t.Fatalf("width larger than retention: %v", err)
	}
	if _, err := old.Aligned(now, 6*time.Hour); !errors.Is(err, ErrPeriod) {
		t.Fatalf("coarse bucket outside configuration: %v", err)
	}
	s, err = old.Aligned(now, retention)
	if err != nil || s.Len() != 1 || s.At(0).Score != 1 {
		t.Fatalf("aligned four-hour bucket: %v %v", s.Entries(), err)
	}
	clock.set(now.Add(retention))
	mustFlush(t, e)
	s, err = e.Rolling(clock.now(), retention)
	if err != nil || s.Len() != 0 {
		t.Fatalf("expiration: %v %v", s.Entries(), err)
	}
	s, err = old.Rolling(now, retention)
	if err != nil || s.Len() != 1 || s.At(0).Score != 3 {
		t.Fatalf("pinned generation: %v %v", s.Entries(), err)
	}
	for _, d := range []time.Duration{-1, time.Minute, 16 * time.Minute, Horizon + 15*time.Minute} {
		if bad, err := New[int64](Config{Retention: d}); err == nil {
			bad.Close()
			t.Fatalf("accepted invalid raw retention %v", d)
		}
	}
}

func TestConfiguredRingPeriods(t *testing.T) {
	const five = 5 * time.Minute
	now := time.Date(2026, 4, 1, 12, 7, 0, 0, time.UTC)
	periods := []time.Duration{five, 15 * time.Minute, 30 * time.Minute}
	e := openEngine[int64](t, newTestClock(now), Config{
		Retention: time.Hour, Periods: periods, MaxEventsPerBucket: 2,
	})
	periods[0] = time.Second // The caller can reuse this slice after construction.
	cutoff := now.Add(-time.Hour)
	writeAll(t, e,
		Event[int64]{At: now.Add(-time.Minute), Key: "a", Score: 8},
		Event[int64]{At: cutoff, Key: "a", Score: 4}, // late, same base slot as the newest
		Event[int64]{At: now.Add(-five), Key: "b", Score: 9},
		Event[int64]{At: now.Add(-time.Minute), Key: "a", Score: 2},
		Event[int64]{At: now.Add(-20 * time.Minute), Key: "b", Score: 7},
	)
	if err := e.Write(Event[int64]{At: now, Key: "b", Score: 999}); !errors.Is(err, ErrBucketFull) {
		t.Fatalf("cap on 5m base bucket: %v", err)
	}
	mustFlush(t, e)
	for _, tc := range []struct {
		at   time.Time
		p    time.Duration
		want []RankEntry[int64]
	}{
		{now, five, []RankEntry[int64]{{Key: "a", Score: 10}}},
		{now, 15 * time.Minute, []RankEntry[int64]{{Key: "a", Score: 10}, {Key: "b", Score: 9}}},
		{now.Add(-20 * time.Minute), 30 * time.Minute, []RankEntry[int64]{{Key: "b", Score: 7}}},
	} {
		got, err := e.Aligned(tc.at, tc.p)
		if err != nil {
			t.Fatal(err)
		}
		checkRank(t, got, tc.want...)
	}
	if _, err := e.Aligned(now, time.Hour); !errors.Is(err, ErrPeriod) {
		t.Fatalf("unconfigured aligned period: %v", err)
	}
	got, err := e.Rolling(now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, got, RankEntry[int64]{Key: "b", Score: 16}, RankEntry[int64]{Key: "a", Score: 14})
}

func TestRejectInvalidRingPeriods(t *testing.T) {
	for _, cfg := range []Config{
		{Periods: []time.Duration{0}},
		{Periods: []time.Duration{-time.Minute}},
		{Periods: []time.Duration{time.Second}},
		{Periods: []time.Duration{time.Minute, time.Minute}},
		{Periods: []time.Duration{time.Hour, time.Minute}},
		{Retention: time.Hour, Periods: []time.Duration{2 * time.Hour}},
		{Retention: time.Minute + 1, Periods: []time.Duration{time.Minute}},
		{Retention: Horizon + time.Minute, Periods: []time.Duration{time.Minute}},
	} {
		if e, err := New[int64](cfg); !errors.Is(err, ErrPeriod) {
			if e != nil {
				e.Close()
			}
			t.Fatalf("config %+v: got %v, want ErrPeriod", cfg, err)
		}
	}
}

func TestPreEpochPartialFiveMinutes(t *testing.T) {
	end := time.Unix(-10, 123).UTC()
	start := end.Add(-5 * time.Minute)
	e := openEngine[float64](t, newTestClock(end), Config{Mode: Max, MaxK: 3})
	writeAll(t, e,
		Event[float64]{At: start.Add(-1), Key: "before", Score: 9},
		Event[float64]{At: end, Key: "after", Score: 10},
		Event[float64]{At: start.Add(time.Nanosecond), Key: "b", Score: -8},
		Event[float64]{At: end.Add(-1), Key: "a", Score: -2.5},
		Event[float64]{At: start, Key: "b", Score: -2.5},
	)
	mustFlush(t, e)
	s, err := e.Rolling(end, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, s, RankEntry[float64]{Key: "a", Score: -2.5}, RankEntry[float64]{Key: "b", Score: -2.5})
	aligned, err := e.Aligned(end, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, aligned, RankEntry[float64]{Key: "after", Score: 10}, RankEntry[float64]{Key: "before", Score: 9}, RankEntry[float64]{Key: "a", Score: -2.5})
}

func TestRollingIncludesUnrankedBucketCandidates(t *testing.T) {
	start := time.Date(2026, 2, 2, 10, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	e := openEngine[int64](t, newTestClock(end), Config{Mode: Sum, MaxK: 1})
	for i := 0; i < 4; i++ {
		at := start.Add(time.Duration(i) * 15 * time.Minute)
		writeAll(t, e, Event[int64]{At: at, Key: fmt.Sprint(i), Score: 7}, Event[int64]{At: at, Key: "steady", Score: 6})
	}
	mustFlush(t, e)
	got, err := e.Rolling(end.Add(-1), time.Hour-time.Nanosecond)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, got, RankEntry[int64]{Key: "steady", Score: 24})
	bucket, err := e.Aligned(start, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, bucket, RankEntry[int64]{Key: "0", Score: 7})
}

func TestPartialBatchAndBucketLimit(t *testing.T) {
	now := time.Date(2026, 2, 2, 12, 7, 0, 0, time.UTC)
	e := openEngine[int64](t, newTestClock(now), Config{MaxK: 4, MaxEventsPerBucket: 2})
	n, err := e.WriteBatch([]Event[int64]{
		{At: now, Key: "a", Score: 1},
		{At: now.Add(-1), Key: "a", Score: 2},
		{At: now.Add(-2), Key: "a", Score: 4},
		{At: now.Add(-time.Hour), Key: "uncommitted", Score: 8},
	})
	if n != 2 || !errors.Is(err, ErrBucketFull) {
		t.Fatalf("WriteBatch = %d, %v, want 2, ErrBucketFull", n, err)
	}
	writeAll(t, e, Event[int64]{At: now.Add(-time.Hour), Key: "b", Score: 5})
	mustFlush(t, e)
	s, err := e.Aligned(now, 24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, s, RankEntry[int64]{Key: "b", Score: 5}, RankEntry[int64]{Key: "a", Score: 3})
}

func TestValidationAndBackwardClock(t *testing.T) {
	for _, cfg := range []Config{{MaxK: -1}, {FlushInterval: -1}, {MaxEventsPerBucket: -1}, {Mode: Mode(255)}} {
		if e, err := New[int64](cfg); err == nil {
			e.Close()
			t.Fatalf("invalid Config %+v accepted", cfg)
		}
	}
	now := time.Date(2026, 2, 2, 12, 7, 0, 0, time.UTC)
	clock := newTestClock(now)
	e := openEngine[float64](t, clock, Config{MaxK: 4})
	for _, score := range []float64{math.NaN(), math.Inf(-1), math.Inf(1)} {
		if err := e.Write(Event[float64]{At: now, Key: "invalid", Score: score}); !errors.Is(err, ErrScore) {
			t.Errorf("score %v: %v", score, err)
		}
	}
	clock.set(now.Add(-2 * time.Hour))
	writeAll(t, e, Event[float64]{At: now, Key: "valid", Score: 3})
	mustFlush(t, e)
	if !e.AsOf().Equal(now) {
		t.Fatalf("watermark moved backward to %v", e.AsOf())
	}
	if _, err := e.Rolling(now.Add(1), time.Minute); !errors.Is(err, ErrFuture) {
		t.Errorf("future rolling query: %v", err)
	}
	for _, width := range []time.Duration{0, -time.Minute, 24*time.Hour + 1} {
		if _, err := e.Rolling(now, width); !errors.Is(err, ErrPeriod) {
			t.Errorf("rolling width %v: %v", width, err)
		}
	}
	if _, err := e.Aligned(now, 5*time.Minute); !errors.Is(err, ErrPeriod) {
		t.Errorf("unsupported aligned period: %v", err)
	}
	current, err := e.Aligned(now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, current, RankEntry[float64]{Key: "valid", Score: 3})
}

func TestTickerPublication(t *testing.T) {
	now := time.Date(2026, 2, 2, 12, 7, 0, 0, time.UTC)
	e := openEngine[int64](t, newTestClock(now), Config{MaxK: 2, FlushInterval: time.Millisecond})
	writeAll(t, e, Event[int64]{At: now, Key: "a", Score: 1})
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for {
		s, err := e.Aligned(now, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if s.Len() != 0 {
			checkRank(t, s, RankEntry[int64]{Key: "a", Score: 1})
			return
		}
		select {
		case <-ticker.C:
		case <-timeout.C:
			t.Fatal("background flush did not publish the event")
		}
	}
}

func TestConcurrentReadersWritersAndClose(t *testing.T) {
	now := time.Date(2026, 2, 2, 12, 7, 0, 0, time.UTC)
	e := openEngine[int64](t, newTestClock(now), Config{MaxK: 4, FlushInterval: 2 * time.Millisecond})
	event := Event[int64]{At: now.Add(-1), Key: "a", Score: 1}
	writeAll(t, e, event)
	mustFlush(t, e)
	held, err := e.Aligned(now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	var acknowledged atomic.Int64
	acknowledged.Store(1)
	startClose := make(chan struct{})
	var workers sync.WaitGroup
	for i := 0; i < 4; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				err := e.Write(event)
				if errors.Is(err, ErrClosed) {
					return
				}
				if err != nil {
					t.Errorf("write: %v", err)
					return
				}
				if acknowledged.Add(1) == 64 {
					close(startClose)
				}
			}
		}()
	}
	for i := 0; i < 4; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				s, err := e.Rolling(now, 5*time.Minute)
				if err != nil || s.Len() != 1 || s.At(0).Score < 1 || held.At(0).Score != 1 {
					t.Errorf("invalid concurrent rolling view %v, err %v", s.Entries(), err)
					return
				}
				s, err = e.Aligned(now, time.Hour)
				if err != nil || s.Len() != 1 || s.At(0).Score < 1 {
					t.Errorf("invalid concurrent aligned view %v, err %v", s.Entries(), err)
					return
				}
				select {
				case <-startClose:
					return
				default:
				}
			}
		}()
	}
	// Flush commands also contend for the writer while readers traverse held snapshots.
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			err := e.Flush()
			if errors.Is(err, ErrClosed) {
				return
			}
			if err != nil {
				t.Errorf("flush: %v", err)
				return
			}
		}
	}()
	<-startClose
	for i := 0; i < 4; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := e.Close(); err != nil {
				t.Errorf("close: %v", err)
			}
		}()
	}
	workers.Wait()
	s, err := e.Aligned(now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, s, RankEntry[int64]{Key: "a", Score: acknowledged.Load()})
	checkRank(t, held, RankEntry[int64]{Key: "a", Score: 1})
}

// Compare the optimized range planner with a linear scan and full sort.
// The clock advances through several ring wraps, with a deterministic mix of
// negative scores, tied keys, late writes, and queries of arbitrary widths.
func TestRollingAgainstEventLog(t *testing.T) {
	for _, cfg := range []Config{
		{Retention: Horizon, MaxK: 5},
		{Retention: Horizon, Mode: Max, MaxK: 5},
		{Retention: 34 * time.Minute, Periods: []time.Duration{5 * time.Minute, 15 * time.Minute, 30 * time.Minute}, MaxK: 5},
		{Retention: 27 * time.Minute, Periods: []time.Duration{3 * time.Minute, 7 * time.Minute}, Mode: Max, MaxK: 5},
	} {
		t.Run(fmt.Sprintf("retention=%s/mode=%d", cfg.Retention, cfg.Mode), func(t *testing.T) {
			rng := rand.New(rand.NewSource(991))
			now := time.Unix(-14*3600, 79).UTC()
			clock := newTestClock(now)
			e := openEngine[int64](t, clock, cfg)
			var events []Event[int64]
			for step := 0; step < 24; step++ {
				now = now.Add(cfg.Retention/6 + time.Duration(rng.Intn(5000)))
				clock.set(now)
				var batch []Event[int64]
				for i := 0; i < 45; i++ {
					at := now.Add(-time.Duration(rng.Int63n(int64(cfg.Retention))))
					ev := Event[int64]{At: at, Key: fmt.Sprintf("k%02d", rng.Intn(12)), Score: int64(rng.Intn(39) - 19)}
					batch = append(batch, ev)
				}
				writeAll(t, e, batch...)
				events = append(events, batch...)
				mustFlush(t, e)
				for i := 0; i < 12; i++ {
					width := time.Duration(rng.Int63n(int64(cfg.Retention))) + 1
					offset := time.Duration(rng.Int63n(int64(cfg.Retention-width) + 1))
					if i == 0 {
						width, offset = cfg.Retention, 0
					}
					end := now.Add(-offset)
					start := end.Add(-width)
					scores := make(map[string]int64)
					for _, ev := range events {
						if ev.At.Before(start) || !ev.At.Before(end) {
							continue
						}
						if cfg.Mode == Max {
							if prev, ok := scores[ev.Key]; !ok || ev.Score > prev {
								scores[ev.Key] = ev.Score
							}
						} else {
							scores[ev.Key] += ev.Score
						}
					}
					want := make([]RankEntry[int64], 0, len(scores))
					for key, score := range scores {
						want = append(want, RankEntry[int64]{Key: key, Score: score})
					}
					sort.Slice(want, func(i, j int) bool {
						if want[i].Score != want[j].Score {
							return want[i].Score > want[j].Score
						}
						return want[i].Key < want[j].Key
					})
					want = want[:min(len(want), cfg.MaxK)]
					view, err := e.Rolling(end, width)
					if err != nil || !slices.Equal(view.Entries(), want) {
						t.Fatalf("step=%d range=[%v,%v) got=%v want=%v err=%v", step, start, end, view.Entries(), want, err)
					}
				}
			}
		})
	}
}
