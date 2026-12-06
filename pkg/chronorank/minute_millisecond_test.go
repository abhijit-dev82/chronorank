package chronorank

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/gob"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestMillisecondWindowsAgainstEventScan(t *testing.T) {
	for _, mode := range []Mode{Sum, Max} {
		millisecondOracle[int64](t, mode)
		millisecondOracle[float64](t, mode)
	}
}

func millisecondOracle[T Score](t *testing.T, mode Mode) {
	t.Helper()
	// Cross the Unix epoch and use a non-UTC display offset for query bounds.
	base := time.Unix(-60, 0).In(time.FixedZone("UTC+5:30", 19800))
	at := func(ms int) time.Time { return base.Add(time.Duration(ms) * time.Millisecond) }
	const m = 60000
	attr, err := ParseMetadata([]byte(`{"tenant":"west"}`))
	if err != nil {
		t.Fatal(err)
	}
	row := func(ms int, key string, value T) WindowEvent[T] {
		return WindowEvent[T]{At: at(ms), Group: "group", Key: key, Score: value, Metadata: attr}
	}
	// The three recurring keys miss each local Top-2. Across the interval
	// "winner" has 15 and "a" wins the tie against "b" for second place.
	// The endpoints straddle a minute and contain a second whole minute.
	rows := []WindowEvent[T]{
		row(m-2, "before", 500), row(m-1, "a", 4), row(m-1, "b", 4), row(m-1, "local1", 7),
		row(m, "a", 4), row(m, "b", 4), row(m+1, "local2", 7), row(m+1, "zero", 5), row(m+1, "zero", -5),
		row(2*m, "a", 4), row(2*m, "b", 4), row(2*m, "local3", 7), row(2*m, "low", -8),
		row(2*m+1, "after", 400), row(m-1, "negative", -7),
		row(m-1, "local1b", 8), row(m, "local2b", 8), row(2*m, "local3b", 8),
		row(m-1, "winner", 5), row(m, "winner", 5), row(2*m, "winner", 5),
		row(3*m, "trailing", 3),
	}
	rows[2].At = rows[2].At.Add(999999 * time.Nanosecond)
	other := row(m, "other-group", 1000)
	other.Group = "elsewhere"
	rows = append(rows, other)
	r := newTestMinutes[T](t, MinuteConfig{MillisecondPrecision: true, Retention: 4 * time.Minute, Windows: []time.Duration{time.Minute}, MaxK: 2, Mode: mode})
	minuteWrite(t, r, rows...)
	if err := r.PublishWithWatermark(at(4*m), at(4*m-1)); err != nil {
		t.Fatal(err)
	}
	held := r.View()
	check := func(v MinuteView[T], events []WindowEvent[T], start, end int) {
		t.Helper()
		totals := map[string]T{}
		for _, e := range events {
			if e.Group != "group" || e.At.Before(at(start)) || !e.At.Before(at(end)) {
				continue
			}
			n, seen := totals[e.Key]
			if mode == Sum {
				totals[e.Key] = n + e.Score
			} else if !seen || e.Score > n {
				totals[e.Key] = e.Score
			}
		}
		var all []RankEntry[T]
		for k, n := range totals {
			all = append(all, RankEntry[T]{Key: k, Score: n, Metadata: attr})
		}
		slices.SortFunc(all, func(a, b RankEntry[T]) int {
			if c := cmp.Compare(b.Score, a.Score); c != 0 {
				return c
			}
			return cmp.Compare(a.Key, b.Key)
		})
		got, err := v.Range("group", at(start), at(end))
		if want := all[:min(len(all), 2)]; err != nil || !slices.Equal(got.Entries(), want) {
			t.Fatalf("mode=%d [%d,%d) board=%v, %v; want %v", mode, start, end, got.Entries(), err, want)
		}
		for _, k := range []string{"a", "b", "winner", "after", "before", "zero", "low", "negative", "missing", "other-group", "late"} {
			want, seen := totals[k]
			e, ok, err := v.Lookup("group", k, at(start), at(end))
			if err != nil || seen != ok || e.Score != want || (ok && (e.Key != k || e.Metadata != attr)) {
				t.Fatalf("mode=%d [%d,%d) %q=%+v, %t, %v; want %v, %t", mode, start, end, k, e, ok, err, want, seen)
			}
		}
	}
	for _, interval := range [][2]int{{m - 1, m}, {m - 1, m + 1}, {m - 1, 2*m + 1}, {m + 1, m + 2}, {m, m}, {m - 1, m - 1}, {0, 4 * m}, {0, 1}, {3*m + 60, 3*m + 61}, {2*m + 1, 2*m + 2}} {
		check(held, rows, interval[0], interval[1])
	}
	for _, tc := range []struct {
		start, end time.Time
		want       error
	}{
		{at(0), at(4*m - 1), nil}, {at(3*m + 1), at(3*m + 2), nil}, {at(0), at(4 * m), ErrIncomplete},
		{at(-1), at(1), ErrExpired}, {at(0), at(4*m + 1), ErrFuture}, {at(2), at(1), ErrPeriod}, {at(m).Add(time.Nanosecond), at(2 * m), ErrPeriod},
	} {
		if err := held.Coverage(tc.start, tc.end); !errors.Is(err, tc.want) {
			t.Fatalf("coverage = %v, want %v", err, tc.want)
		}
		if tc.want != nil && tc.want != ErrIncomplete {
			if _, err := held.Range("group", tc.start, tc.end); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			if _, _, err := held.Lookup("group", "a", tc.start, tc.end); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		}
	}
	aligned, _ := held.Top("group", time.Minute)
	parity, err := held.Range("group", at(3*m), at(4*m))
	if err != nil || !slices.Equal(aligned.Entries(), parity.Entries()) {
		t.Fatal(aligned, parity, err)
	}
	late := []WindowEvent[T]{row(m-1, "late", 30), row(m, "a", 0)}
	minuteWrite(t, r, late...)
	next := minutePublish(t, r, at(4*m))
	if next.Revision() <= held.Revision() {
		t.Fatal("missing correction revision")
	}
	_ = minutePublish(t, r, at(9*m))
	check(held, rows, m-1, 2*m+1)
	check(next, append(rows, late...), m-1, 2*m+1)
}

func TestCheckpointRetainsMillisecondOnlyCorrection(t *testing.T) {
	start := time.Unix(0, 0)
	end := start.Add(time.Minute)
	when := start.Add(time.Second)
	r := newTestMinutes[int64](t, MinuteConfig{Mode: Max, MillisecondPrecision: true})
	w := func(at time.Time, n int64) WindowEvent[int64] { return WindowEvent[int64]{At: at, Key: "k", Score: n} }
	minuteWrite(t, r, w(start, 10))
	old := minutePublish(t, r, end)
	// This late sample leaves the minute MAX unchanged and only affects the
	// millisecond index. Include an open-minute observation in the same cut.
	minuteWrite(t, r, w(when, 0), w(end.Add(time.Millisecond), 30))
	cut := r.Checkpoint([]byte("next"))
	minuteWrite(t, r, w(when, 9))
	var data bytes.Buffer
	if _, err := cut.WriteTo(&data); err != nil {
		t.Fatal(err)
	}
	r2, pos, err := RestoreMinuteRanker[int64](&data)
	if err != nil || string(pos) != "next" {
		t.Fatal(pos, err)
	}
	check := func(v MinuteView[int64], at time.Time, n int64, found bool) {
		t.Helper()
		e, ok, err := v.Lookup("", "k", at, at.Add(time.Millisecond))
		if err != nil || ok != found || e.Score != n {
			t.Fatal(e, ok, err)
		}
	}
	check(old, when, 0, false)
	check(r2.View(), when, 0, false)
	check(minutePublish(t, r2, end), when, 0, true)
	check(minutePublish(t, r, end), when, 9, true)
	check(minutePublish(t, r2, end.Add(time.Minute)), end.Add(time.Millisecond), 30, true)
	check(old, when, 0, false)
}

// This is the wire shape emitted by the original CRMIN v1 writer, which had
// neither a precision field in Config nor a detail field in the bucket rows.
func TestReadHistoricalMinuteOnlyCheckpoint(t *testing.T) {
	var body bytes.Buffer
	body.WriteString("CRMIN\x01")
	enc := gob.NewEncoder(&body)
	// Gob matches public fields by name. Supply a concrete config field,
	// as in the v1 encoder, so decoding also covers its nested schema.
	type legacyConfig struct {
		Retention time.Duration
		Windows   []time.Duration
		MaxK      int
	}
	h := struct {
		Config          legacyConfig
		Head            int64
		Started         bool
		End             time.Time
		Revision        uint64
		Published, Live []int64
	}{legacyConfig{time.Minute, []time.Duration{time.Minute}, 1}, 1, true, time.Unix(60, 0).UTC(), 3, []int64{0}, []int64{0}}
	if err := enc.Encode(h); err != nil {
		t.Fatal(err)
	}
	type bucket struct{ Scores map[string]map[string]int64 }
	if err := enc.Encode(bucket{map[string]map[string]int64{"g": {"x": 6}}}); err != nil {
		t.Fatal(err)
	}
	if err := enc.Encode(bucket{}); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body.Bytes())
	body.Write(sum[:])
	r, _, err := RestoreMinuteRanker[int64](&body)
	if err != nil || r.View().Revision() != 3 {
		t.Fatal(err)
	}
	entry, ok, err := r.View().Lookup("g", "x", time.Unix(0, 0), h.End)
	if err != nil || !ok || entry.Score != 6 {
		t.Fatal(entry, ok, err)
	}
	if _, err := r.View().Range("g", time.Unix(0, 0).Add(time.Millisecond), h.End); !errors.Is(err, ErrPeriod) {
		t.Fatal(err)
	}
}

func TestConcurrentMillisecondPinnedReaderAndCheckpoint(t *testing.T) {
	r := newTestMinutes[int64](t, MinuteConfig{MillisecondPrecision: true})
	start := time.Unix(0, 0)
	a := start.Add(time.Millisecond)
	end := start.Add(time.Minute)
	w := WindowEvent[int64]{At: a, Key: "k", Score: 1}
	minuteWrite(t, r, w)
	held := minutePublish(t, r, end)
	minuteWrite(t, r, w)
	cut := r.Checkpoint(nil)
	read := make(chan error, 1)
	go func() {
		for i := 0; i < 80; i++ {
			e, found, err := held.Lookup("", "k", a, a.Add(time.Millisecond))
			if err != nil || !found || e.Score != 1 {
				read <- fmt.Errorf("held lookup: %+v %v %v", e, found, err)
				return
			}
			var data bytes.Buffer
			if _, err := cut.WriteTo(&data); err != nil {
				read <- err
				return
			}
		}
		read <- nil
	}()
	for i := 0; i < 80; i++ {
		minuteWrite(t, r, w)
		minutePublish(t, r, end)
	}
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	e, found, err := r.View().Lookup("", "k", a, a.Add(time.Millisecond))
	if err != nil || !found || e.Score != 82 {
		t.Fatal(e, found, err)
	}
}

func TestMillisecondFloatSumFollowsMinuteArithmetic(t *testing.T) {
	start := time.Unix(0, 0)
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
	events := []WindowEvent[float64]{
		{At: at(100), Key: "k", Score: 1e16},
		{At: at(60002), Key: "k", Score: -1e16},
		{At: at(60001), Key: "k", Score: 1}, // added after -1e16 and lost to rounding
		{At: at(119999), Key: "k", Score: 1e16},
	}
	for _, fine := range []bool{false, true} {
		r := newTestMinutes[float64](t, MinuteConfig{MillisecondPrecision: fine, Windows: []time.Duration{2 * time.Minute}})
		minuteWrite(t, r, events...)
		v := minutePublish(t, r, at(120000))
		check := func(a, b int, want float64) {
			t.Helper()
			rows, err := v.Range("", at(a), at(b))
			if err != nil || rows.Len() != 1 || rows.At(0).Score != want {
				t.Fatal(rows, err, want)
			}
			e, ok, err := v.Lookup("", "k", at(a), at(b))
			if err != nil || !ok || e.Score != want {
				t.Fatal(e, ok, err, want)
			}
		}
		check(0, 120000, 1e16)
		if fine {
			// Fold the second minute separately even when it is a clipped
			// edge. An arrival-ordered global sum would return 1 here.
			check(1, 119999, 0)
			check(60001, 60002, 1)
		}
	}
}
