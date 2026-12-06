package main

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestReplayAnchorsAtExactCut(t *testing.T) {
	f := newReplayFixture(t, 15*time.Minute)
	ctx := t.Context()
	add := func(i int, at time.Time, key string, score int64) {
		t.Helper()
		if err := f.archive.append(ctx, message{0, int64(i), flowSample(t, at, "t", key, score, 1)}); err != nil {
			t.Fatal(err)
		}
	}
	// One key is already archived at an event time beyond the first fence.
	add(0, f.end.Add(-time.Minute), "small", 0)
	add(1, f.end.Add(time.Second), "future-time", 20)
	for i := 2; i < 104; i++ {
		add(i, f.end.Add(-time.Second), fmt.Sprint(i), int64(i))
	}
	first := f.cert(104, f.end)
	add(104, f.end.Add(-time.Second), "small", 1)
	second := f.cert(105, f.end)
	add(105, f.end.Add(2*time.Second), "small", 3)
	third := f.cert(106, f.end.Add(time.Minute))
	w := f.worker(true)
	reference := f.worker(false)
	verify := func(worker *rankingWorker, q *workerv1.TopKRequest, method string, rows int) {
		t.Helper()
		for _, k := range []string{"", "small", "future-time", "missing"} {
			q.PointKey = nil
			q.K = 10
			if k != "" {
				q.PointKey = &k
				q.K = 1
			}
			want, e := reference.TopK(ctx, q)
			if e != nil {
				t.Fatal(e)
			}
			got, e := worker.TopK(ctx, q)
			if e != nil || !proto.Equal(want, got) {
				t.Fatalf("key %q: %v vs %v: %v", k, got, want, e)
			}
		}
		v, ok := worker.strict.cached(q.Revision)
		if !ok || v.work.method != method || v.work.rows != rows {
			t.Fatalf("recovery work %+v; want %s %d", v.work, method, rows)
		}
	}
	verify(w, topRequest(first), "full", 103)
	verify(w, topRequest(second), "memory", 1)
	verify(w, topRequest(third), "memory", 2)
	// first was evicted; an old pin must never reuse a higher offset.
	verify(w, topRequest(first), "postgres", 0)
	verify(f.worker(true), topRequest(second), "postgres", 1)
	layout := w.strict.layout
	f.exec("UPDATE flow_rank_checkpoints SET payload=substring(payload FROM 1 FOR 20) WHERE layout=$1", layout)
	verify(f.worker(true), topRequest(second), "full", 104)
	f.exec("UPDATE flow_rank_checkpoints SET position=convert_to('{}','UTF8') WHERE layout=$1", layout)
	verify(f.worker(true), topRequest(first), "full", 103)
	f.exec("DELETE FROM flow_rank_checkpoints WHERE layout=$1", layout)
	verify(f.worker(true), topRequest(second), "full", 104)
	expired := first
	expired.Expires = time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	if _, err := w.TopK(ctx, topRequest(expired)); status.Code(err) != codes.OutOfRange {
		t.Fatalf("expired %v", err)
	}
}

func TestColdRequestAdmissionAndCoalescing(t *testing.T) {
	f := newReplayFixture(t, 15*time.Minute)
	w := f.worker(false)
	ctx := t.Context()
	first := f.cert(0, f.end)
	if _, err := w.TopK(ctx, topRequest(first)); err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	started := make(chan struct{}, 1)
	var builds atomic.Int32
	orig := w.strict.replay
	w.strict.replay = func(ctx context.Context, m ownership.Manifest, shard string, c ownership.Cut, start, end time.Time, apply func(sample) error) error {
		builds.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
		return orig(ctx, m, shard, c, start, end, apply)
	}
	// Distinct cuts without adding sample rows. The original remains hot.
	cold := f.cert(0, f.end.Add(time.Minute))
	distinct := f.cert(0, f.end.Add(2*time.Minute))
	res := make(chan error, 9)
	call := func(ctx context.Context, q *workerv1.TopKRequest) { _, err := w.TopK(ctx, q); res <- err }
	go call(ctx, topRequest(cold))
	<-started
	waitCount := func(n int) {
		t.Helper()
		until := time.Now().Add(3 * time.Second)
		for len(w.strict.waiting) != n {
			if time.Now().After(until) {
				t.Fatalf("admitted %d want %d", len(w.strict.waiting), n)
			}
			time.Sleep(time.Millisecond)
		}
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	go call(cancelCtx, topRequest(cold))
	waitCount(2)
	cancel()
	if status.Code(<-res) != codes.Canceled {
		t.Fatal("lost follower cancellation")
	}
	for i := 0; i < 6; i++ {
		go call(ctx, topRequest(cold))
	}
	go call(ctx, topRequest(distinct))
	waitCount(8)
	if _, err := w.TopK(ctx, topRequest(distinct)); status.Code(err) != codes.Unavailable {
		t.Fatal("overload", err)
	}
	if _, err := w.TopK(ctx, topRequest(first)); err != nil {
		t.Fatal("hot read", err)
	}
	if err := f.archive.append(ctx, message{0, 0, flowSample(t, f.end, "t", "write", 5, 1)}); err != nil {
		t.Fatal(err)
	}
	close(gate)
	for i := 0; i < 8; i++ {
		if err := <-res; err != nil {
			t.Fatal(err)
		}
	}
	if builds.Load() != 2 {
		t.Fatal("expected one rebuild per distinct cold revision", builds.Load())
	}
	if len(w.strict.recent) != 2 || !slices.ContainsFunc(w.strict.recent, func(v certifiedView) bool { return v.id == distinct.ID() }) {
		t.Fatal("cache bound")
	}
}

// A reused mutable ranker must expire key metadata on precisely the same floor
// as a full replay, even if the entire delta consists of out-of-order events.
func TestAdjacentCutExpiresKeyMetadata(t *testing.T) {
	f := newReplayFixture(t, 15*time.Minute)
	ctx := t.Context()
	write := func(offset int64, at time.Time, labels string) {
		t.Helper()
		meta, err := chronorank.ParseMetadata([]byte(labels))
		if err != nil {
			t.Fatal(err)
		}
		s := flowSampleWithMetadata(t, at, "t", "k", 1, 1, meta)
		if err = f.archive.append(ctx, message{0, offset, s}); err != nil {
			t.Fatal(err)
		}
	}
	write(0, f.end.Add(-15*time.Minute), `{"owner":"old"}`)
	first := f.cert(1, f.end)
	w := f.worker(true)
	if _, err := w.TopK(ctx, topRequest(first)); err != nil {
		t.Fatal(err)
	}
	write(1, f.end.Add(-time.Minute), `{"owner":"new"}`)
	next := topRequest(f.cert(2, f.end.Add(time.Minute)))
	key := "k"
	next.PointKey = &key
	next.K = 1
	want, err := f.worker(false).TopK(ctx, next)
	if err != nil || len(want.GetEntries()) != 1 {
		t.Fatal(want, err)
	}
	for _, reader := range []*rankingWorker{w, f.worker(true)} {
		got, err := reader.TopK(ctx, next)
		if err != nil || !proto.Equal(want, got) {
			t.Fatal(got, want, err)
		}
	}
}

func TestCheckpointWriterCancellationAndSize(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	buf := boundedBuffer{ctx: ctx}
	if _, err := buf.Write([]byte("prefix")); err != nil {
		t.Fatal(err)
	}
	cancel()
	if n, err := buf.Write([]byte("canceled")); n != 0 || err != context.Canceled {
		t.Fatalf("canceled write: %d %v", n, err)
	}
	buf.ctx = t.Context()
	if n, err := buf.Write(make([]byte, maxAnchorBytes)); n != 0 || err == nil || buf.String() != "prefix" {
		t.Fatalf("oversized write: %d %v", n, err)
	}
}

func TestArchiveTimeDomain(t *testing.T) {
	// RFC3339 can express dates outside PostgreSQL's signed nanosecond column.
	lo, hi := time.Unix(0, -1<<63), time.Unix(0, 1<<63-1)
	for _, at := range []time.Time{lo, hi} {
		if !fitsArchiveTime(at) {
			t.Fatalf("rejected representable instant %v", at)
		}
	}
	for _, at := range []time.Time{lo.Add(-1), hi.Add(1)} {
		if err := (sample{At: at, Flow: "k", Tenant: "t", format: "json", payload: []byte("{}")}).validate(); err == nil {
			t.Fatalf("accepted wrapped instant %v", at)
		}
	}
}

// Fail after a full 256-sample batch has mutated the private writer. The old
// pin and a subsequent successful retry must both remain exact.
func TestFailedDeltaDiscardsMutableRanker(t *testing.T) {
	f := newReplayFixture(t, 15*time.Minute)
	ctx := t.Context()
	f.exec(`INSERT INTO flow_samples(topic,partition_id,source_offset,at_ns,tenant,flow_key,payload_format,payload)
		SELECT $1,0,i,$2,'t','k','json',convert_to(CASE WHEN i=300 THEN '{"bytes":"invalid"}' ELSE '{"bytes":1}' END,'UTF8')
		FROM generate_series(0,300) AS i`, f.archive.topic, f.end.Add(-time.Second).UnixNano())
	f.exec("UPDATE flow_archive_cursors SET next_offset=301 WHERE topic=$1", f.archive.topic)
	w := f.worker(true)
	first := topRequest(f.cert(1, f.end))
	broken := topRequest(f.cert(301, f.end))
	good := topRequest(f.cert(300, f.end))
	check := func(q *workerv1.TopKRequest, score int64) {
		t.Helper()
		reply, err := w.TopK(ctx, q)
		if err != nil || len(reply.GetEntries()) != 1 || reply.Entries[0].GetScore() != score {
			t.Fatalf("expected %d, got %v %v", score, reply, err)
		}
	}
	check(first, 1)
	if _, err := w.TopK(ctx, broken); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	check(first, 1)
	check(good, 300)
}
