//go:build darwin || linux

package main

import (
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

// Use identical groups, key distribution and query widths in both modes.
// Pin one publication. Fixed query offsets make repeat runs comparable.
func measureRanges(view chronorank.MinuteView[int64], src *sampleSource, milliseconds bool) {
	var keys [groups]string
	id := 0
	if src.churn {
		id = (retained + measured - 3) * keysPerMinute
	}
	for g := range keys {
		keys[g] = flow(g, id)
	}
	type interval struct {
		name  string
		end   time.Time
		width time.Duration
	}
	for _, width := range widths[:2] {
		history := view.AsOf().Add(-time.Minute)
		cases := []interval{{"cached", view.AsOf(), width}, {"historical", history, width}}
		if milliseconds {
			cases = append(cases, interval{"two-partial", history.Add(17123 * time.Millisecond), width})
		}
		for _, q := range cases {
			start := q.end.Add(-q.width)
			for _, g := range []int{0, groups / 2, groups - 1} {
				want := expectedRange(src, g, start, q.end)
				s, err := view.Range(src.names[g], start, q.end)
				if err != nil || !slices.Equal(want, s.Entries()) {
					log.Fatalf("%s range oracle: group=%d, %v", q.name, g, err)
				}
			}
			const count = groups * 20
			var sum int64
			t := time.Now()
			for i := 0; i < count; i++ {
				s, err := view.Range(src.names[i%groups], start, q.end)
				if err != nil || s.Len() == 0 {
					log.Fatalf("range: %d rows, %v", s.Len(), err)
				}
				sum += s.At(0).Score
			}
			boardNS := float64(time.Since(t).Nanoseconds()) / count
			t = time.Now()
			for i := 0; i < count; i++ {
				g := i % groups
				entry, ok, err := view.Lookup(src.names[g], keys[g], start, q.end)
				if err != nil || !ok {
					log.Fatalf("point: found=%v, %v", ok, err)
				}
				sum += entry.Score
			}
			fmt.Printf("interval=%s width=%s board_ns/op=%.1f point_ns/op=%.1f checksum=%d\n", q.name, q.width, boardNS, float64(time.Since(t).Nanoseconds())/count, sum)
		}
	}
}
