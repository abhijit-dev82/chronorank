package main

import (
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"os"
	"sync/atomic"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type replayFixture struct {
	t         *testing.T
	archive   postgresArchive
	binding   workerOwnership
	p         scoreProjection
	end       time.Time
	retention time.Duration
}

func newReplayFixture(t *testing.T, retention time.Duration) *replayFixture {
	t.Helper()
	dsn := os.Getenv("FLOWRANK_TEST_DSN")
	if dsn == "" {
		t.Skip("set FLOWRANK_TEST_DSN to run PostgreSQL recovery checks")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	topic := "replay-" + rand.Text()
	f := &replayFixture{t: t, archive: postgresArchive{db, topic}, end: time.Now().UTC().Truncate(time.Minute), retention: retention, p: jsonProjection(t, "bytes")}
	f.binding = workerOwnership{db: db, manifest: ownership.Manifest{Scope: topic, Epoch: 1, Topic: topic, Owners: []string{"worker"}}, id: workerIdentity{scope: topic, shardID: "worker", instanceID: "pod", replicaID: "replica"}}
	f.exec(schema)
	if err = ownership.Init(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	f.exec(readcut.Schema)
	f.exec("INSERT INTO flow_archive_cursors VALUES($1,0,0)", topic)
	layout := f.worker(true).strict.layout
	t.Cleanup(func() {
		for _, stmt := range []string{"DELETE FROM flow_rank_checkpoints WHERE layout=$1", "DELETE FROM chronorank_ownership.publications WHERE scope=$1", "DELETE FROM flow_samples WHERE topic=$1", "DELETE FROM flow_archive_cursors WHERE topic=$1"} {
			arg := topic
			if stmt == "DELETE FROM flow_rank_checkpoints WHERE layout=$1" {
				arg = layout
			}
			if _, err := db.Exec(stmt, arg); err != nil {
				t.Error(err)
			}
		}
	})
	return f
}
func (f *replayFixture) exec(q string, args ...any) {
	f.t.Helper()
	if _, err := f.archive.db.Exec(q, args...); err != nil {
		f.t.Fatal(err)
	}
}
func (f *replayFixture) worker(opt bool) *rankingWorker {
	s := newStrictArchive(&f.binding, f.archive, f.retention, f.p, 5*time.Minute)
	if !opt {
		s.archive = nil
	} // baseline: same precision, always full archive replay on a miss
	ready := new(atomic.Bool)
	ready.Store(true)
	return &rankingWorker{workerIdentity: f.binding.id, strict: s, metricID: f.p.id, ready: ready}
}
func (f *replayFixture) cert(offset int64, end time.Time) readcut.Publication {
	c := readcut.Publication{Scope: f.archive.topic, Epoch: 1, Topic: f.archive.topic, Metric: f.p.id, Offsets: ownership.Cut{0: offset}, Start: end.Add(-f.retention), End: end, Watermark: end, Expires: f.end.Add(time.Hour)}
	data, err := json.Marshal(c)
	if err != nil {
		f.t.Fatal(err)
	}
	// Seed certified fixtures; these tests exercise the real read-side registry.
	f.exec("INSERT INTO chronorank_ownership.publications VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING", c.Scope, c.ID(), string(data), c.Expires)
	return c
}
func topRequest(c readcut.Publication) *workerv1.TopKRequest {
	return &workerv1.TopKRequest{Scope: c.Scope, K: 10, Revision: c.ID(), OwnershipEpoch: c.Epoch, End: timestamppb.New(c.End), WindowMinutes: 5}
}
