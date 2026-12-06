package chronorank

import (
	"errors"
	"math"
	"math/rand"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

func newTestMinutes[T Score](t *testing.T, cfg MinuteConfig) *MinuteRanker[T] {
	t.Helper()
	r, err := NewMinuteRanker[T](cfg)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func minuteWrite[T Score](t *testing.T, r *MinuteRanker[T], events ...WindowEvent[T]) {
	t.Helper()
	if n, err := r.WriteBatch(events); n != len(events) || err != nil {
		t.Fatalf("write accepted %d of %d: %v", n, len(events), err)
	}
}

func minutePublish[T Score](t *testing.T, r *MinuteRanker[T], end time.Time) MinuteView[T] {
	t.Helper()
	if err := r.Publish(end); err != nil {
		t.Fatal(err)
	}
	return r.View()
}

func minuteExpect[T Score](t *testing.T, v MinuteView[T], group string, width time.Duration, want ...RankEntry[T]) {
	t.Helper()
	s, err := v.Top(group, width)
	if err != nil || !slices.Equal(s.Entries(), want) {
		t.Fatalf("%s, group=%q, width=%v: got %v, %v; want %v", v.AsOf(), group, width, s.Entries(), err, want)
	}
}

func TestMinuteConfig(t *testing.T) {
	m := time.Minute
	for _, cfg := range []MinuteConfig{
		{Retention: -m}, {Retention: 3 * time.Second}, {MaxK: -1}, {Mode: 7},
		{Windows: []time.Duration{m, m}}, {Windows: []time.Duration{0}},
		{Windows: []time.Duration{5 * time.Hour}}, {Windows: []time.Duration{time.Second}},
	} {
		if _, err := NewMinuteRanker[int64](cfg); err == nil {
			t.Errorf("accepted invalid configuration: %+v", cfg)
		}
	}
	windows := []time.Duration{m, 2 * m}
	r := newTestMinutes[int64](t, MinuteConfig{Retention: 2 * m, Windows: windows})
	windows[0] = time.Hour
	if _, err := r.View().Top("", m); err != nil {
		t.Fatalf("mutating configuration changed windows: %v", err)
	}
	if _, err := r.View().Top("", time.Hour); !errors.Is(err, ErrPeriod) {
		t.Fatalf("unsupported window: %v", err)
	}
	backing := []time.Duration{time.Second, time.Second}
	short := newTestMinutes[int64](t, MinuteConfig{Retention: m, Windows: backing[:0]})
	minuteExpect(t, short.View(), "", m)
	if backing[0] != time.Second {
		t.Fatal("overwrote caller's empty window slice")
	}
	if !short.View().AsOf().IsZero() {
		t.Fatal("unexpected initial publication time")
	}
}

func TestMinuteBoundariesLateCorrectionsAndLifetime(t *testing.T) {
	// Crossing the epoch forces correct floor division into the minute before it.
	m := time.Minute
	base := time.Unix(0, 0).UTC()
	r := newTestMinutes[int64](t, MinuteConfig{Retention: 5 * m, Windows: []time.Duration{m, 5 * m}})
	ev := func(at time.Time, group, key string, value int64) WindowEvent[int64] {
		return WindowEvent[int64]{At: at, Group: group, Key: key, Score: value}
	}
	minuteWrite(t, r,
		ev(base.Add(-5*m), "", "edge", 1),
		ev(base.Add(-m), "", "a", -8),
		ev(base.Add(-1), "", "b", 0),
		ev(base, "", "open", 100),
		ev(base.Add(-1), "second", "a", -100),
	)
	old := minutePublish(t, r, base)
	minuteExpect(t, old, "", m, RankEntry[int64]{Key: "b", Score: 0}, RankEntry[int64]{Key: "a", Score: -8})
	minuteExpect(t, old, "", 5*m, RankEntry[int64]{Key: "edge", Score: 1}, RankEntry[int64]{Key: "b", Score: 0}, RankEntry[int64]{Key: "a", Score: -8})
	minuteExpect(t, old, "second", m, RankEntry[int64]{Key: "a", Score: -100})
	minuteExpect(t, old, "unknown", m)
	// A late update targets the oldest admissible bucket. The rest of the
	// batch and the currently published view must survive the rejection.
	n, err := r.WriteBatch([]WindowEvent[int64]{
		ev(base.Add(-5*m), "", "edge", 1),
		ev(base.Add(-5*m-1), "", "bad", 500),
		ev(base, "", "unapplied", 500),
	})
	if n != 1 || !errors.Is(err, ErrExpired) {
		t.Fatalf("partial batch: %d %v", n, err)
	}
	again := minutePublish(t, r, base)
	minuteExpect(t, again, "", 5*m, RankEntry[int64]{Key: "edge", Score: 2}, RankEntry[int64]{Key: "b", Score: 0}, RankEntry[int64]{Key: "a", Score: -8})
	now := minutePublish(t, r, base.Add(m))
	minuteExpect(t, now, "", m, RankEntry[int64]{Key: "open", Score: 100})
	minuteExpect(t, now, "", 5*m, RankEntry[int64]{Key: "open", Score: 100}, RankEntry[int64]{Key: "b", Score: 0}, RankEntry[int64]{Key: "a", Score: -8})
	for _, inadmissible := range []time.Time{base, base.Add(m + time.Nanosecond)} {
		if err := r.Publish(inadmissible); err == nil {
			t.Fatal("accepted invalid end")
		}
	}
	if !now.AsOf().Equal(r.View().AsOf()) {
		t.Fatal("invalid publication changed view")
	}
	jump := base.AddDate(10, 0, 0)
	minuteWrite(t, r, ev(jump, "", "new", 7))
	if err := r.Publish(now.AsOf()); !errors.Is(err, ErrExpired) {
		t.Fatalf("publish behind accepted head: %v", err)
	}
	future := minutePublish(t, r, jump.Add(m))
	minuteExpect(t, future, "", 5*m, RankEntry[int64]{Key: "new", Score: 7})
	minuteExpect(t, future, "second", m)
	minuteExpect(t, old, "", 5*m, RankEntry[int64]{Key: "edge", Score: 1}, RankEntry[int64]{Key: "b", Score: 0}, RankEntry[int64]{Key: "a", Score: -8})
}

func TestMinuteFloatingSumAndNegativeMax(t *testing.T) {
	m := time.Minute
	base := time.Unix(0, 0).UTC()
	cfg := MinuteConfig{Retention: 2 * m, Windows: []time.Duration{2 * m}}
	type temperature float64
	r := newTestMinutes[temperature](t, cfg)
	minuteWrite(t, r, WindowEvent[temperature]{At: base, Group: "", Key: "x", Score: 1e25}, WindowEvent[temperature]{At: base.Add(m), Group: "", Key: "x", Score: 1})
	minutePublish(t, r, base.Add(2*m))
	// Subtracting the outgoing 1e25 from a rolling float would lose this 1.
	minuteExpect(t, minutePublish(t, r, base.Add(3*m)), "", 2*m, RankEntry[temperature]{Key: "x", Score: 1})
	n, err := r.WriteBatch([]WindowEvent[temperature]{{At: base.Add(12 * m), Group: "", Key: "bad", Score: temperature(math.Inf(1))}})
	if n != 0 || !errors.Is(err, ErrScore) {
		t.Fatalf("bad score: %d %v", n, err)
	}
	if err := r.Publish(base.Add(3 * m)); err != nil {
		t.Fatal("rejected event advanced clock")
	}
	cfg.Mode = Max
	mx := newTestMinutes[int64](t, cfg)
	minuteWrite(t, mx, WindowEvent[int64]{At: base, Group: "", Key: "one", Score: -15}, WindowEvent[int64]{At: base.Add(m), Group: "", Key: "one", Score: -20})
	minuteExpect(t, minutePublish(t, mx, base.Add(2*m)), "", 2*m, RankEntry[int64]{Key: "one", Score: -15})
	minuteExpect(t, minutePublish(t, mx, base.Add(3*m)), "", 2*m, RankEntry[int64]{Key: "one", Score: -20})
	minuteWrite(t, mx, WindowEvent[int64]{At: base.Add(2 * m), Group: "", Key: "one", Score: -8})
	minuteExpect(t, minutePublish(t, mx, base.Add(3*m)), "", 2*m, RankEntry[int64]{Key: "one", Score: -8})
}

func TestMinuteAgainstEventLog(t *testing.T) {
	// Small repeated signed scores exercise zero totals, inter-bucket
	// cancellations, overlaps, late values in the same key and multiple groups.
	type score int64
	base := time.Unix(-1200, 0).UTC()
	widths := []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}
	cfg := MinuteConfig{Retention: 15 * time.Minute, Windows: widths, MaxK: 6}
	r := newTestMinutes[score](t, cfg)
	rng := rand.New(rand.NewSource(197))
	var history []WindowEvent[score]
	end := base
	for round := 0; round < 80; round++ {
		end = end.Add(time.Duration(rng.Intn(8)) * time.Minute)
		endTime := end.In(time.FixedZone("offset", 19*60+15))
		minutePublish(t, r, endTime)
		for i := 0; i < 25; i++ {
			ev := WindowEvent[score]{
				At:    end.Add(-time.Duration(rng.Intn(16))*time.Minute + time.Duration(rng.Intn(60))*time.Second),
				Group: strconv.Itoa(i % 3), Key: strconv.Itoa(rng.Intn(9)), Score: score(rng.Intn(7) - 3),
			}
			minuteWrite(t, r, ev)
			history = append(history, ev)
		}
		v := minutePublish(t, r, endTime)
		for _, w := range widths {
			for g := 0; g < 3; g++ {
				group := strconv.Itoa(g)
				sums := make(map[string]score)
				for _, ev := range history {
					if ev.Group == group && !ev.At.Before(end.Add(-w)) && ev.At.Before(end) {
						sums[ev.Key] += ev.Score
					}
				}
				entries := make([]RankEntry[score], 0, len(sums))
				for k, v := range sums {
					entries = append(entries, RankEntry[score]{Key: k, Score: v})
				}
				slices.SortFunc(entries, func(a, b RankEntry[score]) int {
					if a.Score > b.Score || a.Score == b.Score && a.Key < b.Key {
						return -1
					}
					if a == b {
						return 0
					}
					return 1
				})
				minuteExpect(t, v, group, w, entries[:min(len(entries), cfg.MaxK)]...)
			}
		}
	}
}

func TestMinuteConcurrentPublication(t *testing.T) {
	r := newTestMinutes[int64](t, MinuteConfig{})
	end := time.Unix(0, 0).UTC()
	minutePublish(t, r, end)
	event := WindowEvent[int64]{At: end.Add(-1), Group: "tenant", Key: "flow", Score: 1}
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 75; j++ {
				if _, err := r.WriteBatch([]WindowEvent[int64]{event}); err != nil {
					t.Error(err)
					return
				}
				if err := r.Publish(end); err != nil {
					t.Error(err)
					return
				}
				v := r.View()
				short, _ := v.Top("tenant", 5*time.Minute)
				long, _ := v.Top("tenant", 4*time.Hour)
				if short.Len() != 1 || long.Len() != 1 || short.At(0) != long.At(0) {
					t.Error("inconsistent generation")
					return
				}
				copy := short.Entries()
				copy[0].Key = "changed by caller"
			}
		}()
	}
	wg.Wait()
	minuteExpect(t, r.View(), "tenant", 5*time.Minute, RankEntry[int64]{Key: "flow", Score: 450})
}

// An already-populated open minute needs no new storage for repeated keys.
// In particular, adapting a caller's batch must not allocate a converted slice.
func TestMinuteFacadeBatchAllocations(t *testing.T) {
	r := newTestMinutes[int64](t, MinuteConfig{})
	batch := make([]WindowEvent[int64], 256)
	for i := range batch {
		batch[i] = WindowEvent[int64]{At: time.Unix(0, 0), Group: "group", Key: "key", Score: 1}
	}
	minuteWrite(t, r, batch...)
	allocs := testing.AllocsPerRun(100, func() {
		if n, err := r.WriteBatch(batch); n != len(batch) || err != nil {
			t.Fatalf("WriteBatch = %d, %v", n, err)
		}
	})
	if allocs != 0 {
		t.Errorf("WriteBatch allocated %.1f objects per warmed batch", allocs)
	}
}
