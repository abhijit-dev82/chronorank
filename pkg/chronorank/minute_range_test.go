package chronorank

import (
	"errors"
	"math/rand"
	"slices"
	"strconv"
	"testing"
	"time"
)

func TestMinuteRangeHiddenWinnerAndCoverage(t *testing.T) {
	r := newTestMinutes[int64](t, MinuteConfig{Retention: 4 * time.Minute, Windows: []time.Duration{time.Minute}, MaxK: 1})
	start := time.Unix(-60, 0).UTC()
	at := func(n int) time.Time { return start.Add(time.Duration(n) * time.Minute) }
	meta, err := ParseMetadata([]byte(`{"id":"c"}`))
	if err != nil {
		t.Fatal(err)
	}
	minuteWrite(t, r, WindowEvent[int64]{At: at(0), Key: "a", Score: 7}, WindowEvent[int64]{At: at(0), Key: "c", Score: 6, Metadata: meta},
		WindowEvent[int64]{At: at(1), Key: "b", Score: 7}, WindowEvent[int64]{At: at(1), Key: "c", Score: 6, Metadata: meta},
		WindowEvent[int64]{At: at(2), Key: "boundary", Score: 100})
	held := minutePublish(t, r, at(3))
	expect := func(v MinuteView[int64], a, b int, want ...RankEntry[int64]) {
		t.Helper()
		s, err := v.Range("", at(a), at(b))
		if err != nil || !slices.Equal(s.Entries(), want) {
			t.Fatalf("[%d,%d): got %+v, %v; want %+v", a, b, s.Entries(), err, want)
		}
	}
	expect(held, 0, 2, RankEntry[int64]{Key: "c", Score: 12, Metadata: meta})
	expect(held, -1, 0)
	expect(held, 1, 1)
	minuteWrite(t, r, WindowEvent[int64]{At: at(0), Key: "a", Score: 5})
	updated := minutePublish(t, r, at(3))
	expect(updated, 0, 2, RankEntry[int64]{Key: "a", Score: 12}) // a wins the tie
	_ = minutePublish(t, r, at(20))
	expect(held, 0, 2, RankEntry[int64]{Key: "c", Score: 12, Metadata: meta})
	for _, tc := range []struct {
		a, b time.Time
		want error
	}{
		{at(-2), at(0), ErrExpired}, {at(0), at(4), ErrFuture}, {at(2), at(1), ErrPeriod},
		{at(0).Add(1), at(2), ErrPeriod}, {at(0), at(2).Add(time.Second), ErrPeriod},
	} {
		if _, err := held.Range("", tc.a, tc.b); !errors.Is(err, tc.want) {
			t.Fatalf("got %v, want %v", err, tc.want)
		}
	}
}

func TestHistoricalRangesAgainstEventScan(t *testing.T) {
	for _, mode := range []Mode{Sum, Max} {
		testHistoricalRange[int64](t, mode)
		testHistoricalRange[float64](t, mode)
	}
}

func testHistoricalRange[T Score](t *testing.T, mode Mode) {
	t.Helper()
	const minutes = 61
	start := time.Unix(0, 0).UTC()
	at := func(m int) time.Time { return start.Add(time.Duration(m) * time.Minute) }
	r := newTestMinutes[T](t, MinuteConfig{Retention: 60 * time.Minute, Windows: []time.Duration{5 * time.Minute, 15 * time.Minute}, Mode: mode, MaxK: 7})
	rng := rand.New(rand.NewSource(161))
	rows := make([]WindowEvent[T], 0, 800)
	for m := 0; m < minutes; m++ {
		for j := 0; j < 12; j++ {
			rows = append(rows, WindowEvent[T]{At: at(m).Add(time.Duration(rng.Intn(60)) * time.Second), Group: strconv.Itoa(rng.Intn(3)), Key: strconv.Itoa(rng.Intn(32)), Score: T(rng.Intn(20) - 16)})
		}
	}
	minuteWrite(t, r, rows...)
	view := minutePublish(t, r, at(minutes))
	for q := 0; q < 100; q++ {
		a := 1 + rng.Intn(55)
		b := a + rng.Intn(minutes-a+1)
		if q == 0 {
			a, b = 3, 40
		}
		group := strconv.Itoa(q % 4)
		totals := map[string]T{}
		for _, e := range rows {
			if e.Group != group || e.At.Before(at(a)) || !e.At.Before(at(b)) {
				continue
			}
			v, exists := totals[e.Key]
			if mode == Sum {
				totals[e.Key] = v + e.Score
			} else if !exists || e.Score > v {
				totals[e.Key] = e.Score
			}
		}
		var want []RankEntry[T]
		for k, v := range totals {
			want = append(want, RankEntry[T]{Key: k, Score: v})
		}
		slices.SortFunc(want, func(a, b RankEntry[T]) int {
			if a.Score > b.Score || (a.Score == b.Score && a.Key < b.Key) {
				return -1
			}
			if a == b {
				return 0
			}
			return 1
		})
		want = want[:min(len(want), 7)]
		got, err := view.Range(group, at(a), at(b))
		if err != nil || !slices.Equal(got.Entries(), want) {
			t.Fatalf("mode %v [%d,%d): got %v, %v; want %v", mode, a, b, got.Entries(), err, want)
		}
	}
}
