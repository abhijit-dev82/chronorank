package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestWorkerPinnedArchivePointOutsideTopK(t *testing.T) {
	end := time.Now().UTC().Truncate(time.Minute)
	p := jsonProjection(t, "bytes")
	m := ownership.Manifest{Scope: "fabric", Epoch: 1, Topic: "input", Owners: []string{"a"}}
	c := readcut.Publication{Scope: m.Scope, Epoch: 1, Topic: m.Topic, Metric: p.id, Offsets: ownership.Cut{0: 105}, Start: end.Add(-15 * time.Minute), End: end, Watermark: end, Expires: end.Add(time.Hour)}
	late := c
	late.Offsets = ownership.Cut{0: 106}
	cuts := map[string]readcut.Publication{c.ID(): c, late.ID(): late}
	var builds atomic.Int64
	s := &strictArchive{manifest: m, shard: "a", retention: time.Hour, periods: []time.Duration{7 * time.Minute, time.Hour}, projection: p, build: make(chan struct{}, 1), waiting: make(chan struct{}, 8),
		lookup: func(_ context.Context, _, id string) (readcut.Publication, error) { return cuts[id], nil },
		replay: func(_ context.Context, _ ownership.Manifest, _ string, offsets ownership.Cut, _, _ time.Time, apply func(sample) error) error {
			builds.Add(1)
			for i := int64(0); i < offsets[0]; i++ {
				key := fmt.Sprint(i)
				score := i
				if i == 105 {
					key = "0"
					score = 1000
				}
				if err := apply(sample{At: end.Add(-time.Minute), Flow: key, Tenant: "tenant", format: "json", payload: []byte(fmt.Sprintf(`{"bytes":%d}`, score))}); err != nil {
					return err
				}
			}
			return nil
		}}
	ready := new(atomic.Bool)
	ready.Store(true)
	w := &rankingWorker{workerIdentity: workerIdentity{scope: "fabric", shardID: "a"}, ready: ready, metricID: p.id, strict: s}
	req := &workerv1.TopKRequest{Scope: "fabric", Revision: c.ID(), OwnershipEpoch: 1, K: 1, WindowMinutes: 5, End: timestamppb.New(end)}
	get := func(key string, want string, score int64) {
		t.Helper()
		req.PointKey = nil
		if key != "" {
			req.PointKey = &key
		}
		b, err := w.TopK(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		if !b.Complete || b.Revision != req.Revision || b.OwnershipEpoch != 1 {
			t.Fatalf("uncertified %v", b)
		}
		if want == "" {
			if len(b.Entries) != 0 {
				t.Fatal(b)
			}
			return
		}
		if len(b.Entries) != 1 || b.Entries[0].GetKey() != want || b.Entries[0].GetScore() != score {
			t.Fatal(b)
		}
	}
	get("", "104", 104)
	get("0", "0", 0)
	get("1", "1", 1)
	get("none", "", 0)
	req.Revision = late.ID()
	get("0", "0", 1000)
	req.Revision = c.ID()
	get("0", "0", 0)
	req.End = timestamppb.New(end.Add(-8 * time.Minute))
	get("", "", 0)
	cut, err := s.generation(t.Context(), c.ID())
	if err != nil {
		t.Fatal(err)
	}
	seven, err := cut.view.Top("tenant", 7*time.Minute)
	if err != nil || seven.Len() == 0 {
		t.Fatal("configured 7m board missing", err)
	}
	req.End = timestamppb.New(end)
	req.WindowMinutes = 60
	if _, err := w.TopK(t.Context(), req); status.Code(err) != codes.OutOfRange {
		t.Fatalf("certified only 15m, got %v", err)
	}
	req.WindowMinutes = 5
	if builds.Load() != 2 {
		t.Fatalf("built %d views", builds.Load())
	}
	req.End = timestamppb.New(end.Add(time.Minute))
	if _, err := w.TopK(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	req.End = timestamppb.New(end.Add(-14 * time.Minute))
	if _, err := w.TopK(t.Context(), req); status.Code(err) != codes.OutOfRange {
		t.Fatal(err)
	}
}

// A restarted process with an empty cache must reconstruct the identical
// revision after the archive has advanced beyond the requested offsets.
func TestPostgresPinnedArchiveAcrossReplacement(t *testing.T) {
	dsn := os.Getenv("FLOWRANK_TEST_DSN")
	if dsn == "" {
		t.Skip("set FLOWRANK_TEST_DSN for pinned archive recovery")
	}
	ctx := t.Context()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, schema); err != nil {
		t.Fatal(err)
	}
	topic := "strict-" + rand.Text()
	defer func() {
		_, _ = db.Exec("DELETE FROM flow_samples WHERE topic=$1", topic)
		_, _ = db.Exec("DELETE FROM flow_archive_cursors WHERE topic=$1", topic)
	}()
	a := postgresArchive{db: db, topic: topic}
	if _, err = a.initialize(ctx, feedFixture{span: bounds{0: {first: 0, end: 0}}}); err != nil {
		t.Fatal(err)
	}
	end := time.Now().UTC().Truncate(time.Minute)
	p := jsonProjection(t, "bytes")
	m := ownership.Manifest{Scope: "scope", Epoch: 1, Topic: topic, Owners: []string{"a"}}
	pub := readcut.Publication{Scope: "scope", Epoch: 1, Topic: topic, Metric: p.id, Offsets: ownership.Cut{0: 1}, Start: end.Add(-15 * time.Minute), End: end, Watermark: end, Expires: end.Add(time.Hour)}
	advanced := pub
	advanced.Offsets = ownership.Cut{0: 2}
	appendSample := func(offset int64) {
		t.Helper()
		err := a.append(ctx, message{partition: 0, offset: offset, sample: sample{At: end.Add(-time.Minute), Tenant: "t", Flow: "key", format: "json", payload: []byte(`{"bytes":5}`)}})
		if err != nil {
			t.Fatal(err)
		}
	}
	check := func(replica string, cut readcut.Publication, score int64, want codes.Code) {
		t.Helper()
		id := workerIdentity{scope: "scope", shardID: "a", replicaID: replica, instanceID: replica}
		ready := new(atomic.Bool)
		ready.Store(true)
		s := newStrictArchive(&workerOwnership{manifest: m, db: db, id: id}, a, 15*time.Minute, p)
		s.lookup = func(context.Context, string, string) (readcut.Publication, error) { return cut, nil }
		w := rankingWorker{workerIdentity: id, ready: ready, metricID: p.id, strict: s}
		key := "key"
		r, err := w.TopK(ctx, &workerv1.TopKRequest{Scope: m.Scope, Revision: cut.ID(), OwnershipEpoch: 1, K: 1, PointKey: &key, WindowMinutes: 5, End: timestamppb.New(end)})
		if status.Code(err) != want {
			t.Fatalf("got %v want %v", err, want)
		}
		if err == nil && (len(r.Entries) != 1 || r.Entries[0].GetScore() != score || r.GetRevision() != cut.ID()) {
			t.Fatalf("bad replay: %v", r)
		}
	}
	appendSample(0)
	check("first", pub, 5, codes.OK)
	check("warming", advanced, 0, codes.FailedPrecondition)
	appendSample(1)
	check("replacement", pub, 5, codes.OK)
	check("replacement", advanced, 10, codes.OK)
}
