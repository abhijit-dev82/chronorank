package main

import (
	"context"
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
)

// Run each mode/history pair in a separate test process. This fixed sample
// benchmark times the worker RPC handler, including registry SQL, materializing
// a complete cut, and building the reply. Setup and trace generation are untimed.
func TestMeasureCertifiedWorker(t *testing.T) {
	mode := os.Getenv("FLOWRANK_COLD_BENCH")
	if mode == "" {
		t.Skip("opt-in measurement; see docs/cold-recovery.md")
	}
	if mode != "full" && mode != "checkpoint" {
		t.Fatal("use full or checkpoint")
	}
	minutes, err := strconv.Atoi(os.Getenv("FLOWRANK_HISTORY_MIN"))
	if err != nil || minutes < 5 || minutes > 240 {
		t.Fatal("set FLOWRANK_HISTORY_MIN between 5 and 240")
	}
	const runs = 100
	f := newReplayFixture(t, time.Duration(minutes)*time.Minute)
	n := int64(minutes * 240) // four samples per event-time second
	topic := f.archive.topic
	f.exec(`INSERT INTO flow_samples(topic,partition_id,source_offset,at_ns,tenant,flow_key,payload_format,payload)
		SELECT $1,0,i,$2::bigint + i*250000000,'t'||(i%32),'key'||(i%512),'json',convert_to('{"bytes":1}','UTF8')
		FROM generate_series(0,$3::bigint-1) AS i`, topic, f.end.Add(-f.retention).UnixNano(), n)
	f.exec(`INSERT INTO flow_samples(topic,partition_id,source_offset,at_ns,tenant,flow_key,payload_format,payload)
		SELECT $1,0,$2::bigint+i,$3::bigint+i*1000000,'t0','key0','json',convert_to('{"bytes":1}','UTF8')
		FROM generate_series(0,23) AS i`, topic, n, f.end.Add(-time.Second).UnixNano())
	f.exec("UPDATE flow_archive_cursors SET next_offset=$2 WHERE topic=$1", topic, n+24)
	// Record the actual PostgreSQL access path, including filtered rows and
	// buffer touches. Sample rows returned alone cannot rule out a table scan.
	f.exec("ANALYZE flow_samples")
	plan, err := f.archive.db.QueryContext(t.Context(), "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) "+offsetTailRows, topic, 0, n, n+8, f.end.Add(-f.retention).UnixNano(), f.end.UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	for plan.Next() {
		var line string
		if err := plan.Scan(&line); err != nil {
			plan.Close()
			t.Fatal(err)
		}
		t.Log(line)
	}
	if err := plan.Close(); err != nil {
		t.Fatal(err)
	}
	if err := plan.Err(); err != nil {
		t.Fatal(err)
	}
	qs := make([]*workerv1.TopKRequest, 4)
	for i := range qs {
		qs[i] = topRequest(f.cert(n+int64(i*8), f.end))
	}
	opt := mode == "checkpoint"
	read := func(w *rankingWorker, q *workerv1.TopKRequest) (time.Duration, recoveryWork) {
		t.Helper()
		begin := time.Now()
		r, err := w.TopK(t.Context(), q)
		d := time.Since(begin)
		if err != nil || !r.GetComplete() || len(r.Entries) != 10 {
			t.Fatalf("incomplete worker response: %v %v", r, err)
		}
		v, _ := w.strict.cached(q.Revision)
		return d, v.work
	}
	read(f.worker(opt), qs[0])
	stop, cancel := context.WithCancel(t.Context())
	defer cancel()
	type writes struct {
		n       int
		elapsed time.Duration
		err     error
	}
	written := make(chan writes, 1)
	go func() {
		start := time.Now()
		var out writes
		defer func() { out.elapsed = time.Since(start); written <- out }()
		s := sample{At: f.end, Tenant: "live", Flow: "outside-pin", format: "json", payload: []byte(`{"bytes":1}`)}
		for stop.Err() == nil {
			e := f.archive.append(stop, message{0, n + 24 + int64(out.n), s})
			if e != nil {
				if stop.Err() == nil {
					out.err = e
				}
				return
			}
			out.n++
		}
	}()
	peak := make(chan uint64, 1)
	go func() {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		var high uint64
		for {
			select {
			case <-stop.Done():
				peak <- high
				return
			case <-tick.C:
				var mem runtime.MemStats
				runtime.ReadMemStats(&mem)
				high = max(high, mem.HeapAlloc)
			}
		}
	}()
	var cold [3][]time.Duration
	var work [3]recoveryWork
	var hot []time.Duration
	for i := 0; i < runs; i++ {
		w := f.worker(opt)
		read(w, qs[0])
		// Read the cached base on a second goroutine during the adjacent rebuild.
		done := make(chan struct{})
		ready := make(chan struct{})
		type hotResult struct {
			samples []time.Duration
			err     error
		}
		hits := make(chan hotResult, 1)
		go func() {
			var result hotResult
			defer func() { hits <- result }()
			close(ready)
			for {
				before := time.Now()
				r, err := w.TopK(t.Context(), qs[0])
				if err != nil || !r.GetComplete() {
					result.err = fmt.Errorf("hot request: %v", err)
					return
				}
				result.samples = append(result.samples, time.Since(before))
				select {
				case <-done:
					return
				case <-time.After(time.Millisecond):
				}
			}
		}()
		<-ready
		d, a := read(w, qs[1])
		close(done)
		r := <-hits
		if r.err != nil {
			t.Fatal(r.err)
		}
		hot = append(hot, r.samples...)
		cold[0] = append(cold[0], d)
		work[0] = a
		read(w, qs[2])
		read(w, qs[3]) // evict qs[1] and move the mutable cut past it
		if _, ok := w.strict.cached(qs[1].Revision); ok {
			t.Fatal("expected eviction")
		}
		d, a = read(w, qs[1])
		cold[1] = append(cold[1], d)
		work[1] = a
		d, a = read(f.worker(opt), qs[1])
		cold[2] = append(cold[2], d)
		work[2] = a
	}
	cancel()
	wr := <-written
	high := <-peak
	if wr.err != nil || wr.n == 0 {
		t.Fatal("archive writer", wr)
	}
	pct := func(x []time.Duration, q float64) time.Duration {
		slices.Sort(x)
		return x[int(math.Ceil(float64(len(x))*q))-1]
	}
	for i, label := range []string{"adjacent", "evicted", "replacement"} {
		t.Logf("%s %s %dm n=%d p50=%s p95=%s p99=%s rows=%d checkpoint_bytes=%d via=%s",
			mode, label, minutes, runs, pct(cold[i], .50), pct(cold[i], .95), pct(cold[i], .99), work[i].rows, work[i].bytes, work[i].method)
	}
	t.Logf("hot_n=%d hot_p99=%s peak_sampled_heap_MiB=%.1f archive_writes_per_s=%.1f", len(hot), pct(hot, .99), float64(high)/(1<<20), float64(wr.n)/wr.elapsed.Seconds())
}
