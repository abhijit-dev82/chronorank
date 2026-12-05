// Run with go run ./testdata/capacity on Linux or macOS. This probe uses the
// public engine API and synthetic time. Each invocation measures a new process.
package main

import (
	"fmt"
	"runtime"
	"syscall"
	"time"

	"github.com/abhijit-dev82/chronorank"
)

const (
	tenants   = 16
	keys      = 4096
	buckets   = 16
	batchSize = 256
	k         = 100
)

type tenant struct {
	engine *chronorank.Engine[int64]
	keys   []string
}

func usage() syscall.Rusage {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		panic(err)
	}
	return r
}

func cpuTime() time.Duration {
	r := usage()
	return time.Duration(r.Utime.Nano() + r.Stime.Nano())
}

func memory(label string) {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	rssBytes := usage().Maxrss
	if runtime.GOOS == "linux" {
		rssBytes *= 1024
	}
	fmt.Printf("%s post_gc_live_heap_mib=%.3f process_peak_rss_mib=%.3f\n",
		label, float64(m.HeapAlloc)/(1<<20), float64(rssBytes)/(1<<20))
}

func timed(label string, units int, f func()) {
	startCPU, start := cpuTime(), time.Now()
	f()
	elapsed, cpu := time.Since(start), cpuTime()-startCPU
	fmt.Printf("%s units=%d cpu_s=%.6f wall_s=%.6f cpu_us_per_unit=%.6f\n",
		label, units, cpu.Seconds(), elapsed.Seconds(), cpu.Seconds()*1e6/float64(units))
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		panic("peak RSS conversion supports Darwin and Linux")
	}
	runtime.GOMAXPROCS(2)
	fmt.Printf("%s %s/%s GOMAXPROCS=2 tenants=%d keys_per_tenant=%d events=%d\n",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, tenants, keys, tenants*keys*buckets)
	end := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	start := end.Add(-4 * time.Hour)
	memory("empty_process")
	var ts [tenants]tenant
	for i := range ts {
		e, err := chronorank.New[int64](chronorank.Config{
			Mode: chronorank.Sum, MaxK: k, Now: func() time.Time { return end },
			// Explicit publication keeps publication CPU separate from ingestion.
			FlushInterval: 24 * time.Hour,
		})
		must(err)
		ts[i] = tenant{engine: e, keys: make([]string, keys)}
		for j := range ts[i].keys {
			ts[i].keys[j] = fmt.Sprintf("tenant%02d/key%05d", i, j)
		}
	}
	memory("empty_engines_with_key_dictionaries")

	timed("ingest_event", tenants*keys*buckets, func() {
		var batch [batchSize]chronorank.Event[int64]
		for bucket := 0; bucket < buckets; bucket++ {
			bucketStart := start.Add(time.Duration(bucket) * 15 * time.Minute)
			for i := range ts {
				for first := 0; first < keys; first += batchSize {
					for j := range batch {
						offset := time.Duration(first+j) * (15 * time.Minute) / keys
						batch[j] = chronorank.Event[int64]{At: bucketStart.Add(offset), Key: ts[i].keys[first+j], Score: 1}
					}
					n, err := ts[i].engine.WriteBatch(batch[:])
					must(err)
					if n != len(batch) {
						panic("incomplete batch")
					}
				}
			}
		}
	})
	timed("initial_flush_per_tenant", tenants, func() {
		for i := range ts {
			must(ts[i].engine.Flush())
		}
	})
	memory("published_four_hours")

	// Use an end just inside a bucket to exercise general rolling queries;
	// matching an aligned 15-minute or hourly interval takes a cached path.
	rollingEnd := end.Add(-time.Second)
	for _, tc := range []struct {
		label     string
		queryEnd  time.Time
		width     time.Duration
		wantScore int64
		rounds    int
	}{
		{"rolling_5m", rollingEnd, 5 * time.Minute, 1, 24},
		{"rolling_15m", rollingEnd, 15 * time.Minute, 1, 24},
		{"rolling_1h", rollingEnd, time.Hour, 4, 24},
		{"rolling_4h", rollingEnd, 4 * time.Hour, 16, 24},
		{"aligned_15m", end, 15 * time.Minute, 1, 2048},
		{"aligned_1h", end, time.Hour, 4, 2048},
	} {
		timed(tc.label, tc.rounds*tenants, func() {
			var total int64
			for n := 0; n < tc.rounds; n++ {
				for i := range ts {
					s, err := ts[i].engine.Rolling(tc.queryEnd, tc.width)
					must(err)
					if s.Len() != k {
						panic("incorrect result count")
					}
					for j := 0; j < s.Len(); j++ {
						total += s.At(j).Score
					}
				}
			}
			if total != tc.wantScore*k*tenants*int64(tc.rounds) {
				panic("incorrect ranking checksum")
			}
		})
	}
	// Refresh four already populated levels per tenant, with one late event
	// in the most recent bucket. Include the single write in the timed work.
	const rounds = 8
	timed("hot_write_plus_flush_per_tenant", tenants*rounds, func() {
		for n := 0; n < rounds; n++ {
			for i := range ts {
				must(ts[i].engine.Write(chronorank.Event[int64]{At: rollingEnd, Key: ts[i].keys[0], Score: 1}))
				must(ts[i].engine.Flush())
			}
		}
	})
	memory("after_queries_and_hot_flushes")
	for i := range ts {
		must(ts[i].engine.Close())
	}
}
