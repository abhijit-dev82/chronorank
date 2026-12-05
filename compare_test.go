package chronorank

import (
	"fmt"
	"slices"
	"sort"
	"testing"
	"time"
)

// BenchmarkWindowStrategies measures queries over the same immutable data.
// The baseline keeps a timestamp-ordered log, binary-searches the bounds,
// groups matching records, and uses the same heap and tie order as the engine.
// Setup excludes ingestion, late insertion, snapshot publication, and retention.
func BenchmarkWindowStrategies(b *testing.B) {
	for _, cardinality := range []int{1000, 100_000} {
		b.Run(fmt.Sprintf("keys=%d", cardinality), func(b *testing.B) {
			benchmarkWindowStrategies(b, cardinality)
		})
	}
}

func benchmarkWindowStrategies(b *testing.B, cardinality int) {
	const (
		eventCount = 200_000
		maxK       = 100
	)
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	start := now.Add(-time.Hour)
	e := openEngine[int64](b, newTestClock(now), Config{MaxK: maxK})
	keys := benchmarkKeys(cardinality)
	type record struct {
		offset time.Duration
		key    string
		score  int64
	}
	log := make([]record, eventCount)
	batch := make([]Event[int64], 0, 256)
	for i := range log {
		offset := time.Duration(i) * (time.Hour / eventCount)
		log[i] = record{offset: offset, key: keys[i%len(keys)], score: int64(i%31 - 10)}
		batch = append(batch, Event[int64]{At: start.Add(offset), Key: log[i].key, Score: log[i].score})
		if len(batch) == cap(batch) || i == len(log)-1 {
			writeAll(b, e, batch...)
			batch = batch[:0]
		}
	}
	mustFlush(b, e)
	for _, tc := range []struct {
		name  string
		end   time.Time
		width time.Duration
	}{
		{"Rolling5m", now.Add(-5 * time.Minute), 5 * time.Minute},
		{"Rolling50m", now.Add(-5 * time.Minute), 50 * time.Minute},
		{"Aligned15m", now, 15 * time.Minute},
	} {
		b.Run(tc.name, func(b *testing.B) {
			logQuery := func() Snapshot[int64] {
				endOffset := tc.end.Sub(start)
				first := sort.Search(len(log), func(i int) bool { return log[i].offset >= endOffset-tc.width })
				last := sort.Search(len(log), func(i int) bool { return log[i].offset >= endOffset })
				scores := make(map[string]int64)
				for _, event := range log[first:last] {
					scores[event.key] += event.score
				}
				return topK(scores, maxK)
			}
			engineQuery := func() Snapshot[int64] {
				s, err := e.Rolling(tc.end, tc.width)
				if err != nil {
					b.Fatal(err)
				}
				return s
			}
			want, got := logQuery(), engineQuery()
			if want.Len() != maxK || !slices.Equal(want.Entries(), got.Entries()) {
				b.Fatal("ranked entries differ between the two strategies")
			}
			for _, strategy := range []struct {
				name  string
				query func() Snapshot[int64]
			}{{"OrderedLog", logQuery}, {"ChronoRank", engineQuery}} {
				b.Run(strategy.name, func(b *testing.B) {
					b.ReportAllocs()
					var sum int64
					for i := 0; i < b.N; i++ {
						snapshot := strategy.query()
						for j := 0; j < snapshot.Len(); j++ {
							entry := snapshot.At(j)
							sum += entry.Score + int64(len(entry.Key))
						}
					}
					benchmarkWindowChecksum = sum
				})
			}
		})
	}
}

var benchmarkWindowChecksum int64
