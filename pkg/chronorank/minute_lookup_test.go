package chronorank

import (
	"errors"
	"testing"
	"time"
)

func TestMinuteLookupBelowCutoffAcrossCorrections(t *testing.T) {
	m := time.Minute
	start := time.Unix(0, 0).UTC()
	end := start.Add(2 * m)
	r := newTestMinutes[int64](t, MinuteConfig{Retention: 2 * m, MaxK: 1})
	attr, err := ParseMetadata([]byte(`{"name":"flow b"}`))
	if err != nil {
		t.Fatal(err)
	}
	ev := func(at time.Time, key string, score int64) WindowEvent[int64] {
		e := WindowEvent[int64]{At: at, Key: key, Score: score}
		if key == "b" {
			e.Metadata = attr
		}
		return e
	}
	minuteWrite(t, r, ev(start, "a", 10), ev(start, "b", 3), ev(start, "z", 5), ev(start.Add(m), "z", -5))
	held := minutePublish(t, r, end)
	minuteExpect(t, held, "", 2*m, RankEntry[int64]{Key: "a", Score: 10})
	check := func(v MinuteView[int64], key string, want int64, exists bool) {
		t.Helper()
		e, ok, err := v.Lookup("", key, start, end)
		if e.Score != want || ok != exists || err != nil || (exists && e.Key != key) || (key == "b" && e.Metadata != attr) {
			t.Fatalf("key %s, got %+v, %t, %v; want %d, %t", key, e, ok, err, want, exists)
		}
	}
	check(held, "b", 3, true)
	check(held, "z", 0, true)
	check(held, "absent", 0, false)
	minuteWrite(t, r, ev(start.Add(m), "b", 8))
	newer := minutePublish(t, r, end)
	rolled := minutePublish(t, r, end.Add(m))
	check(held, "b", 3, true)
	check(newer, "b", 11, true)
	if _, found, err := rolled.Lookup("", "b", start, end); found || !errors.Is(err, ErrExpired) {
		t.Fatal(found, err)
	}
	if n := testing.AllocsPerRun(100, func() { _, _, _ = newer.Lookup("", "b", start, end) }); n != 0 {
		t.Fatalf("lookup allocated %.0f times", n)
	}
}

func TestMinuteLookupNegativeMax(t *testing.T) {
	r := newTestMinutes[float64](t, MinuteConfig{Mode: Max})
	start := time.Unix(0, 0).UTC()
	end := start.Add(3 * time.Minute)
	minuteWrite(t, r, WindowEvent[float64]{At: start, Key: "k", Score: -2.25}, WindowEvent[float64]{At: start.Add(time.Minute), Key: "k", Score: -4.5}, WindowEvent[float64]{At: end, Key: "k", Score: 5})
	e, found, err := minutePublish(t, r, end).Lookup("", "k", start, end)
	if err != nil || !found || e.Score != -2.25 {
		t.Fatal(e, found, err)
	}
}
