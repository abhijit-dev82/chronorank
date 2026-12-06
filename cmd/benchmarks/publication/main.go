// Command publication measures batch acknowledgments at a UTC minute rollover.
// Use the same binary source, machine and GOMAXPROCS when comparing revisions.
package main

import (
	"flag"
	"fmt"
	"log"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"time"

	cr "github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

type event = cr.WindowEvent[int64]

func write(r *cr.MinuteRanker[int64], batch []event) {
	if n, err := r.WriteBatch(batch); err != nil || n != len(batch) {
		log.Fatalf("accepted %d of %d: %v", n, len(batch), err)
	}
}

func percentile(sorted []time.Duration, permille int) time.Duration {
	return sorted[(len(sorted)*permille+999)/1000-1]
}

func main() {
	profile := flag.String("profile", "hot", "hot, groups, churn or late")
	rounds := flag.Int("minutes", 80, "measured publication rounds")
	keys := flag.Int("keys", 8192, "contributions per simulated minute")
	flag.Parse()
	if !slices.Contains([]string{"hot", "groups", "churn", "late"}, *profile) || *rounds < 1 || *keys < 128 {
		log.Fatal("invalid benchmark arguments")
	}
	const workers, batches, size = 8, 4, 16
	const window = 5 * time.Minute
	r, err := cr.NewMinuteRanker[int64](cr.MinuteConfig{Retention: 15 * time.Minute, Windows: []time.Duration{window, 15 * time.Minute}, MaxK: 100})
	if err != nil {
		log.Fatal(err)
	}
	at := time.Unix(0, 0).UTC()
	load := make([]event, *keys)
	for i := range load {
		group := "0"
		if *profile == "groups" {
			group = strconv.Itoa(i % 128)
		}
		load[i] = event{Key: strconv.Itoa(i), Group: group, Score: 1}
	}
	latencies := make([]time.Duration, 0, *rounds*workers*batches)
	publish := make([]time.Duration, 0, *rounds)
	var benchTime, steady time.Duration
	var allocated, objects, peakHeap, checksum uint64
	for round := 0; round < 15+*rounds; round++ {
		for i := range load {
			load[i].At = at
			if *profile == "churn" {
				load[i].Key = strconv.Itoa(round*len(load) + i)
			}
		}
		start := time.Now()
		for i := 0; i < len(load); i += 128 {
			write(r, load[i:min(i+128, len(load))])
		}
		if round >= 15 {
			steady += time.Since(start)
		}
		end := at.Add(time.Minute)
		if round < 15 {
			if err := r.Publish(end); err != nil {
				log.Fatal(err)
			}
			at = end
			continue
		}
		var requests [workers][size]event
		for w := range requests {
			for j := range requests[w] {
				e := load[(w*size+j)%len(load)]
				e.At = end
				if *profile == "late" {
					e.At = at.Add(-2 * time.Minute)
				}
				requests[w][j] = e
			}
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		durations := make([]time.Duration, workers*batches)
		entered := make(chan struct{})
		done := make(chan time.Duration, 1)
		start = time.Now()
		go func() {
			t := time.Now()
			close(entered)
			if err := r.Publish(end); err != nil {
				log.Fatal(err)
			}
			done <- time.Since(t)
		}()
		<-entered
		var wg sync.WaitGroup
		for w := range requests {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for j := 0; j < batches; j++ {
					t := time.Now()
					write(r, requests[w][:])
					durations[w*batches+j] = time.Since(t)
				}
			}(w)
		}
		wg.Wait()
		publish = append(publish, <-done)
		benchTime += time.Since(start)
		runtime.ReadMemStats(&after)
		peakHeap = max(peakHeap, after.HeapAlloc)
		allocated += after.TotalAlloc - before.TotalAlloc
		objects += after.Mallocs - before.Mallocs
		latencies = append(latencies, durations...)
		at = end
	}
	t := time.Now()
	for i := 0; i < 100000; i++ {
		b, err := r.View().Top("0", window)
		if err != nil || b.Len() == 0 {
			log.Fatal("missing board")
		}
		checksum += uint64(b.At(0).Score)
	}
	read := time.Since(t)
	slices.Sort(latencies)
	slices.Sort(publish)
	fmt.Printf("profile=%s keys=%d samples=%d batch=%d ack_p50=%s ack_p99=%s ack_p999=%s publish_p50=%s publish_p99=%s mixed_events/s=%.0f steady_ns/event=%.1f read_ns/op=%.1f allocated_B/round=%d allocs/round=%d sampled_peak_heap_MiB=%.1f checksum=%d\n",
		*profile, *keys, len(latencies), size, percentile(latencies, 500), percentile(latencies, 990), percentile(latencies, 999), percentile(publish, 500), percentile(publish, 990),
		float64(len(latencies)*size)/benchTime.Seconds(), float64(steady.Nanoseconds())/float64(len(load)*len(publish)), float64(read.Nanoseconds())/100000,
		allocated/uint64(*rounds), objects/uint64(*rounds), float64(peakHeap)/(1<<20), checksum)
}
