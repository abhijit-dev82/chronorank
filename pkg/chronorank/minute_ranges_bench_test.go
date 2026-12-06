package chronorank

import (
	"fmt"
	"strconv"
	"testing"
	"time"
)

// Compare a workload with two configured widths to materializing all sixty.
// Both rank identical rolling input and answer the same 37-minute request.
func BenchmarkMinuteRangeStrategies(b *testing.B) {
	for _, eager := range []bool{false, true} {
		widths := []time.Duration{5 * time.Minute, 15 * time.Minute}
		name := "two-widths"
		if eager {
			name = "sixty-widths"
			widths = nil
			for i := 1; i <= 60; i++ {
				widths = append(widths, time.Duration(i)*time.Minute)
			}
		}
		b.Run(name, func(b *testing.B) {
			r, err := NewMinuteRanker[int64](MinuteConfig{Retention: time.Hour, Windows: widths, MaxK: 10})
			if err != nil {
				b.Fatal(err)
			}
			end := time.Unix(0, 0).UTC()
			rows := make([]WindowEvent[int64], 512)
			for i := range rows {
				rows[i] = WindowEvent[int64]{Group: "g", Key: strconv.Itoa(i), Score: int64(i + 1)}
			}
			advance := func(b *testing.B) {
				b.Helper()
				for i := range rows {
					rows[i].At = end
				}
				if n, err := r.WriteBatch(rows); err != nil || n != len(rows) {
					b.Fatal(n, err)
				}
				end = end.Add(time.Minute)
				if err := r.Publish(end); err != nil {
					b.Fatal(err)
				}
			}
			for i := 0; i < 60; i++ {
				advance(b)
			}
			read := func(b *testing.B) {
				var s Snapshot[int64]
				var err error
				if eager {
					s, err = r.View().Top("g", 37*time.Minute)
				} else {
					s, err = r.View().Range("g", end.Add(-37*time.Minute), end)
				}
				if err != nil || s.Len() != 10 || s.At(0).Score != 37*512 {
					b.Fatal("range", s.Len(), err)
				}
			}
			b.Run("range", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					read(b)
				}
			})
			b.Run("ingest-publish-and-range", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					advance(b)
					for j := 0; j < 64; j++ {
						if _, err := r.View().Top("g", 5*time.Minute); err != nil {
							b.Fatal(err)
						}
					}
					read(b)
				}
				b.ReportMetric(float64(len(rows)*b.N)/b.Elapsed().Seconds(), "events/s")
			})
		})
	}
}

func BenchmarkMinutePointCardinality(b *testing.B) {
	for _, keys := range []int{16, 1024, 65536} {
		r, err := NewMinuteRanker[int64](MinuteConfig{Retention: time.Hour, Windows: []time.Duration{15 * time.Minute}, MaxK: 1})
		if err != nil {
			b.Fatal(err)
		}
		start := time.Unix(0, 0).UTC()
		rows := make([]WindowEvent[int64], keys)
		for i := range rows {
			rows[i] = WindowEvent[int64]{Group: "g", Key: strconv.Itoa(i), Score: int64(i)}
		}
		for i := 0; i < 15; i++ {
			for k := range rows {
				rows[k].At = start.Add(time.Duration(i) * time.Minute)
			}
			if _, err := r.WriteBatch(rows); err != nil {
				b.Fatal(err)
			}
		}
		end := start.Add(15 * time.Minute)
		if err := r.Publish(end); err != nil {
			b.Fatal(err)
		}
		v := r.View()
		b.Run(fmt.Sprintf("%d-keys", keys), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				row, ok, err := v.Lookup("g", "1", start, end)
				if !ok || err != nil || row.Score != 15 {
					b.Fatal(row, ok, err)
				}
			}
		})
	}
}
