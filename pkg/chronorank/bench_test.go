package chronorank

import (
	"fmt"
	"strconv"
	"testing"
	"time"
)

func benchmarkKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "entity-" + strconv.Itoa(i)
	}
	return keys
}

// Each of four 15-minute buckets contains one event per key. Rolling scans
// two partial buckets and combines all candidates from two complete buckets.
func BenchmarkRead(b *testing.B) {
	for _, cardinality := range []int{1000, 10000} {
		b.Run(fmt.Sprintf("keys=%d", cardinality), func(b *testing.B) {
			now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
			e := openEngine[int64](b, newTestClock(now), Config{MaxK: 100})
			keys := benchmarkKeys(cardinality)
			batch := make([]Event[int64], cardinality)
			for bucket := 0; bucket < 4; bucket++ {
				start := now.Add(-time.Hour + time.Duration(bucket)*15*time.Minute)
				for i, key := range keys {
					batch[i] = Event[int64]{
						At:  start.Add(time.Duration(i) * (15 * time.Minute) / time.Duration(cardinality)),
						Key: key, Score: int64(1 + i%31),
					}
				}
				writeAll(b, e, batch...)
			}
			mustFlush(b, e)
			end := now.Add(-5 * time.Minute)
			b.Run("Aligned", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					s, err := e.Aligned(end, time.Hour)
					if err != nil || s.Len() != 100 {
						b.Fatalf("unexpected aligned snapshot, len=%d err=%v", s.Len(), err)
					}
				}
			})
			b.Run("Rolling50m", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					s, err := e.Rolling(end, 50*time.Minute)
					if err != nil || s.Len() != 100 {
						b.Fatalf("unexpected rolling snapshot, len=%d err=%v", s.Len(), err)
					}
				}
			})
		})
	}
}

// Each timed operation includes acceptance by the writer. Every 4096 events
// the clock advances a base bucket, bounding the synthetic live history at
// roughly 393k events even for long benchmark runs. The final case includes a
// synchronous publication every 4096 events to expose ongoing snapshot cost.
func BenchmarkWrite(b *testing.B) {
	for _, scenario := range []struct {
		name      string
		batchSize int
		publish   bool
	}{
		{"Single", 1, false},
		{"Batch256", 256, false},
		{"Batch256WithFlush", 256, true},
	} {
		b.Run(scenario.name, func(b *testing.B) {
			now := time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC)
			clock := newTestClock(now)
			e := openEngine[int64](b, clock, Config{MaxK: 100})
			keys := benchmarkKeys(8192)
			batch := make([]Event[int64], scenario.batchSize)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				first := i * scenario.batchSize
				if first%4096 == 0 && first != 0 {
					if scenario.publish {
						if err := e.Flush(); err != nil {
							b.Fatal(err)
						}
					}
					now = now.Add(15 * time.Minute)
					clock.set(now)
				}
				for j := range batch {
					batch[j] = Event[int64]{At: now, Key: keys[(first+j)%len(keys)], Score: 1}
				}
				if scenario.batchSize == 1 {
					if err := e.Write(batch[0]); err != nil {
						b.Fatal(err)
					}
				} else if n, err := e.WriteBatch(batch); err != nil || n != len(batch) {
					b.Fatalf("WriteBatch = %d, %v", n, err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(b.N)*float64(scenario.batchSize)/b.Elapsed().Seconds(), "events/s")
		})
	}
}
