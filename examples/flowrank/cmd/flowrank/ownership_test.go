package main

import (
	"crypto/rand"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	"github.com/abhijit-dev82/chronorank/services/ownership"
)

func TestMisroutedRecoveryStopsBeforeReady(t *testing.T) {
	end := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	m := ownership.Manifest{Scope: "test", Epoch: 1, Topic: "flows", Owners: []string{"a", "b"}}
	binding := &workerOwnership{manifest: m, id: workerIdentity{shardID: "a"}}
	s := flowSample(t, end.Add(-time.Minute), "tenant", "x", 6, 1)
	wrong := 1 - m.Partition("x")
	s.partition = wrong
	clock := func() time.Time { return end }
	for _, archived := range []bool{false, true} {
		db := snapshotFixture{next: cursors{0: 0, 1: 0}}
		feed := feedFixture{span: bounds{0: {0, 0}, 1: {0, 0}}}
		if archived {
			db.rows = []sample{s}
			db.next[wrong] = 1
		} else {
			feed.log = []message{{partition: wrong, offset: 0, sample: s}}
		}
		feed.span[wrong] = span{first: 0, end: 1}
		err := recoverAndFollowOwned(t.Context(), db, feed, testRanker(t, "minute", nil, clock), 4*time.Hour, jsonProjection(t, "bytes"), clock, nil, func() { t.Fatal("premature readiness") }, binding)
		if err == nil || !strings.Contains(err.Error(), "misrouted ranking key") {
			t.Errorf("archived=%t: %v", archived, err)
		}
	}
	if _, err := (ownedSource{source: feedFixture{span: bounds{0: {}}}, m: m}).bounds(t.Context()); err == nil {
		t.Fatal("accepted change in physical partition count")
	}
}

// Replay a retained prefix and a live tail under old, replacement, and rollback
// manifests. A copy of every shard uses the same inputs as its sibling. Later
// archived observations must never appear in an earlier named source cut.
func TestPostgresOwnershipArchiveAndLive(t *testing.T) {
	dsn := os.Getenv("FLOWRANK_TEST_DSN")
	if dsn == "" {
		t.Skip("set FLOWRANK_TEST_DSN to exercise archive ownership")
	}
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := sql.Open("postgres", dsn)
	check(err)
	defer db.Close()
	_, err = db.ExecContext(ctx, schema)
	check(err)
	check(ownership.Init(ctx, db))
	topic := "owned-" + rand.Text()
	defer func() {
		for _, table := range []string{"chronorank_ownership.progress", "chronorank_ownership.epochs", "chronorank_ownership.scopes"} {
			_, _ = db.Exec("DELETE FROM "+table+" WHERE scope=$1", topic)
		}
		_, _ = db.Exec("DELETE FROM flow_samples WHERE topic=$1", topic)
		_, _ = db.Exec("DELETE FROM flow_archive_cursors WHERE topic=$1", topic)
	}()
	a := postgresArchive{db, topic}
	old := ownership.Manifest{Scope: topic, Epoch: 1, Topic: topic, Owners: []string{"a", "b"}}
	moved := ownership.Manifest{Scope: topic, Epoch: 2, Topic: topic, Owners: []string{"b", "a"}}
	back := old
	back.Epoch = 3
	if _, err := a.initialize(ctx, feedFixture{span: bounds{0: {}, 1: {first: 1, end: 3}}}); err == nil {
		t.Fatal("bootstrapped a new archive with missing Kafka history")
	}
	var seeded int
	check(db.QueryRowContext(ctx, "SELECT count(*) FROM flow_archive_cursors WHERE topic=$1", topic).Scan(&seeded))
	if seeded != 0 {
		t.Fatalf("failed bootstrap left %d partition cursors", seeded)
	}
	_, err = a.initialize(ctx, feedFixture{span: bounds{0: {}, 1: {}}})
	check(err)
	end := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { return end }
	p := jsonProjection(t, "bytes")
	offsets := ownership.Cut{0: 0, 1: 0}
	event := func(tenant, key string, value int64) message {
		part := old.Partition(key)
		n := offsets[part]
		offsets[part]++
		return message{part, n, flowSample(t, end.Add(-time.Minute), tenant, key, value, 1)}
	}
	check(a.append(ctx, event("one", "x", 6)))
	check(a.append(ctx, event("one", "y", 10)))
	prefix := ownership.Cut{0: offsets[0], 1: offsets[1]}
	tail := []message{event("two", "x", 6), event("two", "z", 10)}
	total := ownership.Cut{0: offsets[0], 1: offsets[1]}
	fence := bounds{0: {0, total[0]}, 1: {0, total[1]}}
	for _, m := range []ownership.Manifest{old, moved, back} {
		check(ownership.Stage(ctx, db, m))
		// Exercise serving from either replica without summing both.
		for _, replica := range []string{"primary", "secondary"} {
			var boards [][]chronorank.RankEntry[int64]
			for _, shard := range m.Owners {
				id := workerIdentity{scope: topic, shardID: shard, replicaID: replica, instanceID: fmt.Sprintf("%s-%s-%d", shard, replica, m.Epoch)}
				binding := &workerOwnership{manifest: m, db: db, id: id}
				r := testRanker(t, "minute", nil, clock)
				ready := false
				err := recoverAndFollowOwned(ctx, a, feedFixture{span: fence, log: tail}, r, 4*time.Hour, p, clock, nil, func() {
					ready = true
					b, err := r.View().Top("", 5*time.Minute)
					check(err)
					boards = append(boards, b.Entries()[:min(b.Len(), 1)])
				}, binding)
				if !ready || err == nil || !strings.Contains(err.Error(), "Kafka reader stopped") {
					t.Fatalf("epoch %d shard %s: ready=%v err=%v", m.Epoch, shard, ready, err)
				}
			}
			got := chronorank.MergeTopK(boards, 1)
			if len(got) != 1 || got[0].Key != "x" || got[0].Score != 12 {
				t.Fatalf("epoch %d replica %s: %v", m.Epoch, replica, got)
			}
		}
	}
	for _, e := range tail {
		check(a.append(ctx, e))
	}
	check(a.append(ctx, event("two", "x", 500)))
	collect := func(cut ownership.Cut) ([]int64, error) {
		var scores []int64
		err := a.restoreCut(ctx, moved, moved.Owner("", "x"), cut, end.Add(-5*time.Minute), end, func(s sample) error {
			if s.Flow == "x" {
				val, err := p.score(s)
				if err != nil {
					return err
				}
				scores = append(scores, val)
			}
			return nil
		})
		return scores, err
	}
	got, err := collect(prefix)
	check(err)
	if !slices.Equal(got, []int64{6}) {
		t.Fatal("prefix replay", got)
	}
	got, err = collect(total)
	check(err)
	if !slices.Equal(got, []int64{6, 6}) {
		t.Fatal("post-cut leakage", got)
	}
	if _, err = collect(ownership.Cut{0: offsets[0] + 1, 1: offsets[1]}); err == nil {
		t.Fatal("served cut beyond archive")
	}
	// A legacy producer bypasses archiver-side validation; strict replay
	// still rejects the split before returning any board.
	wrong := 1 - old.Partition("x")
	check(a.append(ctx, message{wrong, offsets[wrong], flowSample(t, end.Add(-time.Minute), "two", "x", 6, 1)}))
	offsets[wrong]++
	if _, err = collect(offsets); err == nil || !strings.Contains(err.Error(), "misrouted ranking key") {
		t.Fatalf("did not catch split: %v", err)
	}
}
