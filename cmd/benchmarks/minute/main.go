//go:build darwin || linux

// Command minute measures the public minute ranker on normalized synthetic
// flow observations. Run each distribution in a fresh process (Linux or macOS).
package main

import (
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"runtime"
	"slices"
	"strconv"
	"syscall"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

const (
	groups        = 1000
	samplesPer15m = 407812
	retained      = 240
	measured      = 30
	keysPerMinute = 4
	top           = 100
)

var widths = []time.Duration{5 * time.Minute, 15 * time.Minute, time.Hour, 4 * time.Hour}

func through(minute int) int { return (minute/15)*samplesPer15m + (minute%15)*samplesPer15m/15 }

// A 16-byte opaque binary string holds a directional IPv4 five-tuple plus
// padding. The explicit group is a tenant ID, independent of key construction.
func flow(group, id int) string {
	var b [16]byte
	binary.BigEndian.PutUint32(b[0:4], 0x0a000001+uint32(group))
	binary.BigEndian.PutUint32(b[4:8], 0x0a100001+uint32(id))
	binary.BigEndian.PutUint16(b[8:10], uint16(1024+id%60000))
	binary.BigEndian.PutUint16(b[10:12], 443)
	b[12] = 6
	return string(b[:])
}

func flowID(seq, minute int, churn bool) int {
	id := seq / groups % keysPerMinute
	if churn {
		id += minute * keysPerMinute
	}
	return id
}

func bytesEstimate(seq int) int64 { return int64(64+seq%1437) * 1000 }

// Identically sized, immutable attributes. The exporter/interface combination
// distinguishes every tenant-flow pair in both generated distributions.
func flowMetadata(group, id int) chronorank.Metadata {
	data := fmt.Sprintf(`{"dst_port":443,"exporter":"leaf-%04d","ingress":"if-%04d","region":"dc-%02d","transport":"tcp"}`, group, id, group%4)
	m, err := chronorank.ParseMetadata([]byte(data))
	if err != nil {
		log.Fatal(err)
	}
	return m
}

type fixture struct {
	key      string
	metadata chronorank.Metadata
}

type sampleSource struct {
	start        time.Time
	churn        bool
	withMetadata bool
	names        [groups]string
	keys         [groups][keysPerMinute]fixture
	events       []chronorank.WindowEvent[int64]
}

func (s *sampleSource) minute(n int) []chronorank.WindowEvent[int64] {
	if s.churn || n == 0 {
		for group := range s.keys {
			for k := range s.keys[group] {
				id := k
				if s.churn {
					id += n * keysPerMinute
				}
				f := fixture{key: flow(group, id)}
				if s.withMetadata {
					f.metadata = flowMetadata(group, id)
				}
				s.keys[group][k] = f
			}
		}
	}
	first, last := through(n), through(n+1)
	at := s.start.Add(time.Duration(n) * time.Minute)
	rows := s.events[:last-first]
	for i := range rows {
		seq := first + i
		group := seq % groups
		f := s.keys[group][seq/groups%keysPerMinute]
		rows[i] = chronorank.WindowEvent[int64]{
			At:       at.Add(time.Minute * time.Duration(i) / time.Duration(len(rows))),
			Group:    s.names[group],
			Key:      f.key,
			Score:    bytesEstimate(seq),
			Metadata: f.metadata,
		}
	}
	return rows
}

func usage() (time.Duration, float64) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		log.Fatal(err)
	}
	rss := float64(ru.Maxrss)
	if runtime.GOOS == "linux" {
		rss *= 1024
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano()), rss / (1 << 20)
}

// Reconstruct selected tenants directly from the logical event sequence then
// independently sort all scores. No generated key cache or ranker state is used.
func verify(r *chronorank.MinuteRanker[int64], source *sampleSource) {
	view := r.View()
	for _, g := range []int{0, groups / 2, groups - 1} {
		for _, width := range widths {
			want := expectedRange(source, g, view.AsOf().Add(-width), view.AsOf())
			got, err := view.Top(source.names[g], width)
			if err != nil || !slices.Equal(want, got.Entries()) {
				log.Fatalf("oracle mismatch: group=%d width=%s err=%v", g, width, err)
			}
		}
	}
}

func expectedRange(source *sampleSource, group int, start, end time.Time) []chronorank.RankEntry[int64] {
	sums := make(map[int]int64)
	for n := int(start.Sub(source.start) / time.Minute); source.start.Add(time.Duration(n) * time.Minute).Before(end); n++ {
		at := source.start.Add(time.Duration(n) * time.Minute)
		first, last := through(n), through(n+1)
		seq := first + (groups+group-first%groups)%groups
		for ; seq < last; seq += groups {
			event := at.Add(time.Minute * time.Duration(seq-first) / time.Duration(last-first))
			if !event.Before(start) && event.Before(end) {
				sums[flowID(seq, n, source.churn)] += bytesEstimate(seq)
			}
		}
	}
	want := make([]chronorank.RankEntry[int64], 0, len(sums))
	for id, v := range sums {
		row := chronorank.RankEntry[int64]{Key: flow(group, id), Score: v}
		if source.withMetadata {
			row.Metadata = flowMetadata(group, id)
		}
		want = append(want, row)
	}
	slices.SortFunc(want, func(a, b chronorank.RankEntry[int64]) int {
		if c := cmp.Compare(b.Score, a.Score); c != 0 {
			return c
		}
		return cmp.Compare(a.Key, b.Key)
	})
	return want[:min(top, len(want))]
}

type cost struct{ cpu, wall time.Duration }

func (c *cost) measure(f func()) {
	before, _ := usage()
	start := time.Now()
	f()
	c.wall += time.Since(start)
	after, _ := usage()
	c.cpu += after - before
}

func main() {
	churn := flag.Bool("churn", false, "replace each tenant's four flow keys every minute")
	metadata := flag.Bool("metadata", false, "attach fixed, flow-specific JSON metadata to every observation")
	stats := flag.Bool("stats", false, "collect ranker state counters at publication")
	milliseconds := flag.Bool("milliseconds", false, "retain a millisecond index for partial-minute queries")
	ranges := flag.Bool("ranges", false, "measure pinned range and point queries after the four-hour fill")
	flag.Parse()
	runtime.GOMAXPROCS(2)
	r, err := chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{
		MillisecondPrecision: *milliseconds, CollectStats: *stats, Retention: retained * time.Minute, Windows: widths, MaxK: top, Mode: chronorank.Sum,
	})
	if err != nil {
		log.Fatal(err)
	}
	source := sampleSource{
		start: time.Date(2026, 4, 1, 8, 0, 0, 0, time.UTC), churn: *churn, withMetadata: *metadata,
		events: make([]chronorank.WindowEvent[int64], (samplesPer15m+14)/15),
	}
	for g := range source.names {
		source.names[g] = "tenant-" + strconv.Itoa(g)
	}
	if err := r.Publish(source.start); err != nil {
		log.Fatal(err)
	}
	var write, publish cost
	for n := 0; n < retained+measured; n++ {
		if n == retained {
			runtime.GC()
			write, publish = cost{}, cost{}
		}
		batch := source.minute(n)
		write.measure(func() {
			for len(batch) > 0 {
				part := batch[:min(256, len(batch))]
				accepted, err := r.WriteBatch(part)
				if err != nil || accepted != len(part) {
					log.Fatalf("admission: n=%d err=%v", accepted, err)
				}
				batch = batch[len(part):]
			}
		})
		publish.measure(func() {
			if err := r.Publish(source.start.Add(time.Duration(n+1) * time.Minute)); err != nil {
				log.Fatal(err)
			}
		})
	}
	// Drop the generator batch and its references to flow keys and metadata.
	// The ranker remains live for subsequent queries.
	source.events = nil
	clear(source.keys[:])
	runtime.GC()
	_, rss := usage()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	fmt.Printf("go=%s %s/%s groups=%d new_keys_each_minute=%t samples_per_quarter=%d retained_events=%d measured_events=%d\n",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, groups, *churn, samplesPer15m,
		through(retained), through(retained+measured)-through(retained))
	payloadBytes := 0
	if *metadata {
		payloadBytes = len(flowMetadata(0, 0).Bytes())
	}
	fmt.Printf("metadata=%t payload_bytes_per_flow=%d\n", *metadata, payloadBytes)
	fmt.Printf("milliseconds=%t write_events/s=%.0f\n", *milliseconds, float64(through(retained+measured)-through(retained))/write.wall.Seconds())
	fmt.Printf("live_heap_MiB=%.2f peak_RSS_MiB=%.2f write_wall_ms/min=%.3f write_cpu_ms/min=%.3f publish_wall_ms/min=%.3f publish_cpu_ms/min=%.3f\n",
		float64(m.HeapAlloc)/(1<<20), rss, write.wall.Seconds()*1000/measured, write.cpu.Seconds()*1000/measured,
		publish.wall.Seconds()*1000/measured, publish.cpu.Seconds()*1000/measured)
	if sample, ok := r.Stats(); ok {
		fmt.Printf("buckets=%d bucket_groups=%d bucket_keys=%d window_keys=%d published_rows=%d created_keys=%d evicted_keys=%d accepted=%d late=%d rejected=%d last_publish=%s\n",
			sample.OccupiedBuckets, sample.BucketGroups, sample.BucketKeys, sample.WindowKeys, sample.PublishedRows, sample.CreatedBucketKeys, sample.EvictedBucketKeys, sample.Accepted, sample.Late, sample.Rejected, sample.PublishDuration)
	}
	verify(r, &source)
	if *ranges {
		measureRanges(r.View(), &source, *milliseconds)
		return
	}
	for _, w := range widths[:2] {
		const repeats = 2000
		var checksum int64
		start := time.Now()
		for i := 0; i < repeats; i++ {
			for _, group := range source.names {
				s, err := r.View().Top(group, w)
				if err != nil {
					log.Fatal(err)
				}
				for j := 0; j < s.Len(); j++ {
					e := s.At(j)
					checksum += int64(len(e.Key)) + e.Score
				}
			}
		}
		fmt.Printf("window=%s full_read_ns/op=%.2f checksum=%d\n", w, float64(time.Since(start).Nanoseconds())/(repeats*groups), checksum)
	}
	for _, w := range widths[:2] {
		measureJSON(r, &source.names, w)
	}
	fmt.Println("oracle=passed")
}

// Time a local board response including lookup, copying the winners and JSON
// serialization. Render the fixture's binary five-tuples as printable hex
// keys in both arms. The encoded byte count verifies the payload is consumed.
func measureJSON(r *chronorank.MinuteRanker[int64], names *[groups]string, width time.Duration) {
	const repeats = 10
	const count = groups * repeats
	var size int64
	runtime.GC()
	start := time.Now()
	for i := 0; i < repeats; i++ {
		for _, name := range names {
			view := r.View()
			s, err := view.Top(name, width)
			if err != nil {
				log.Fatal(err)
			}
			rows := s.Entries()
			for j := range rows {
				rows[j].Key = hex.EncodeToString([]byte(rows[j].Key))
			}
			data, err := json.Marshal(rankapi.Board{AsOf: view.AsOf(), MetricID: rankapi.LegacyMetricID, Entries: rows})
			if err != nil {
				log.Fatal(err)
			}
			size += int64(len(data))
		}
	}
	fmt.Printf("window=%s json_ns/op=%.2f json_bytes/op=%.1f\n", width, float64(time.Since(start).Nanoseconds())/count, float64(size)/count)
}
