package chronorank

import (
	"slices"
	"strconv"
	"testing"
	"time"
)

// BenchmarkMinuteHotWindows compares complete reads of the same high-cardinality
// SUM result through the original rolling reader and the minute publisher.
func BenchmarkMinuteHotWindows(b *testing.B) {
	end := time.Date(2026, 4, 1, 9, 7, 0, 0, time.UTC)
	start := end.Add(-30 * time.Minute)
	widths := []time.Duration{5 * time.Minute, 15 * time.Minute}
	r, err := NewMinuteRanker[int64](MinuteConfig{Retention: time.Hour, Windows: widths, MaxK: 100})
	if err != nil {
		b.Fatal(err)
	}
	if err = r.Publish(start); err != nil {
		b.Fatal(err)
	}
	baseline := openEngine[int64](b, newTestClock(end), Config{MaxK: 100})
	const perMinute = 3000
	events := make([]Event[int64], perMinute)
	grouped := make([]WindowEvent[int64], perMinute)
	for minute := 0; minute < 30; minute++ {
		at := start.Add(time.Duration(minute) * time.Minute)
		for j := range events {
			seq := minute*perMinute + j
			key := "flow-" + strconv.Itoa(seq%60_000)
			score := int64(64+seq%1437) * 1000 // estimated bytes at 1:1,000 sampling
			stamp := at.Add(time.Minute * time.Duration(j) / perMinute)
			events[j] = Event[int64]{At: stamp, Key: key, Score: score}
			grouped[j] = WindowEvent[int64]{At: stamp, Group: "fabric", Key: key, Score: score}
		}
		writeAll(b, baseline, events...)
		n, err := r.WriteBatch(grouped)
		if err != nil || n != len(grouped) {
			b.Fatalf("minute admission: n=%d err=%v", n, err)
		}
		if err := r.Publish(at.Add(time.Minute)); err != nil {
			b.Fatal(err)
		}
	}
	mustFlush(b, baseline)
	for _, w := range widths {
		want, err := baseline.Rolling(end, w)
		if err != nil {
			b.Fatal(err)
		}
		got, err := r.View().Top("fabric", w)
		if err != nil || want.Len() != 100 || !slices.Equal(want.Entries(), got.Entries()) {
			b.Fatalf("rank mismatch for %s: %v", w, err)
		}
		b.Run(w.String(), func(b *testing.B) {
			for _, tc := range []struct {
				name string
				read func() (Snapshot[int64], error)
			}{
				{"Rolling", func() (Snapshot[int64], error) { return baseline.Rolling(end, w) }},
				{"Minute", func() (Snapshot[int64], error) { return r.View().Top("fabric", w) }},
			} {
				b.Run(tc.name, func(b *testing.B) {
					b.ReportAllocs()
					var sum int64
					for i := 0; i < b.N; i++ {
						rows, err := tc.read()
						if err != nil {
							b.Fatal(err)
						}
						for j := 0; j < rows.Len(); j++ {
							row := rows.At(j)
							sum += row.Score + int64(len(row.Key))
						}
					}
					benchmarkWindowChecksum = sum
				})
			}
		})
	}
}
