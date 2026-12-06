package query

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
)

func TestOwnershipMoveCrashAndRollback(t *testing.T) {
	dsn := os.Getenv("CHRONORANK_TEST_DSN")
	if dsn == "" {
		t.Skip("set CHRONORANK_TEST_DSN for ownership cutover")
	}
	ctx := t.Context()
	store, err := openPGStore(ctx, dsn, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	db := store.db
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(ownership.Init(ctx, db))
	scope := "move-" + rand.Text()
	defer func() {
		for _, table := range []string{"chronorank_ownership.progress", "chronorank_ownership.epochs", "chronorank_ownership.scopes", "chronorank_registry.shards", "chronorank_registry.scopes"} {
			_, _ = db.Exec("DELETE FROM "+table+" WHERE scope=$1", scope)
		}
	}()
	old := ownership.Manifest{Scope: scope, Epoch: 1, Topic: scope, Owners: []string{"a", "b", "a"}}
	check(ownership.Stage(ctx, db, old))
	if _, err = ownership.Active(ctx, db, scope); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("staging exposed an active epoch", err)
	}
	beat := func(id, replica string, ready bool) {
		_, err := store.heartbeat(ctx, &workerv1.HeartbeatRequest{Scope: scope, ShardId: id, ReplicaId: replica, InstanceId: replica, Endpoint: "grpc://" + replica + ":7777", Ready: ready})
		check(err)
	}
	cut := ownership.Cut{0: 4, 1: 8, 2: 0}
	publish := func(m ownership.Manifest, id, replica string, cut ownership.Cut) {
		check(ownership.Report(ctx, db, m, id, replica, replica, cut))
		beat(id, replica, true)
	}
	expectActive := func(m ownership.Manifest) {
		active, err := ownership.Active(ctx, db, scope)
		check(err)
		if !active.Equal(m) {
			t.Fatal("active", active, "want", m)
		}
	}
	publish(old, "a", "old-a", cut)
	publish(old, "b", "old-b", cut)
	check(ownership.Activate(ctx, db, scope, 0, 1, cut))
	g := &Gateway{shared: store, now: time.Now, timeout: time.Second}
	for _, param := range []string{"scope", "region"} {
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/top?"+param+"="+scope+"&window=5m&k=1", nil))
		if w.Code != http.StatusConflict {
			t.Fatalf("v1 query for managed scope: %d %s", w.Code, w.Body.String())
		}
	}
	next := old
	next.Epoch = 2
	next.Owners = []string{"c", "b", "a"}
	if err := ownership.StageIfActive(ctx, db, next, []int64{2}); err == nil {
		t.Fatal("staged replacement from a release that drops the serving epoch")
	}
	if _, err := ownership.At(ctx, db, scope, 2); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("rejected release left a staged manifest", err)
	}
	check(ownership.StageIfActive(ctx, db, next, []int64{1, 2}))
	check(ownership.Stage(ctx, db, next))
	check(ownership.StageIfActive(ctx, db, old, []int64{1, 2}))
	expectActive(old)
	differentOld := old
	differentOld.Owners = next.Owners
	if err := ownership.Stage(ctx, db, differentOld); err == nil {
		t.Fatal("changed an immutable older manifest")
	}
	changed := next
	changed.Owners = []string{"b", "b", "a"}
	if err := ownership.Stage(ctx, db, changed); err == nil {
		t.Fatal("overwrote immutable epoch")
	}
	publish(next, "a", "new-a", cut)
	publish(next, "b", "new-b", cut)
	publish(next, "c", "replacement", ownership.Cut{0: 3, 1: 8, 2: 0})
	if err := ownership.Activate(ctx, db, scope, 1, 2, cut); err == nil {
		t.Fatal("activated lagging replacement")
	}
	expectActive(old)
	publish(next, "c", "replacement", cut)
	beat("c", "replacement", false)
	if err := ownership.Activate(ctx, db, scope, 1, 2, cut); err == nil {
		t.Fatal("activated dead replacement")
	}
	expectActive(old)
	// Keep ingesting beyond the cut; the sibling process's evidence must
	// cover every partition independently even if the old owner has died.
	beat("a", "old-a", false)
	advanced := ownership.Cut{0: 11, 1: 14, 2: 2}
	publish(next, "c", "sibling", advanced)
	check(ownership.Activate(ctx, db, scope, 1, 2, cut))
	expectActive(next)
	if err := ownership.StageIfActive(ctx, db, old, []int64{1}); err == nil {
		t.Fatal("reconciled an old-only release after cutover")
	}
	for _, proof := range []ownership.Cut{{0: 4, 1: 14, 2: 0}, {0: 11, 1: 8, 2: 2}} {
		tx, err := db.BeginTx(ctx, nil)
		check(err)
		check(ownership.RecordCut(ctx, tx, next, proof))
		check(tx.Commit())
	}
	if err := ownership.Activate(ctx, db, scope, 1, 2, cut); err == nil {
		t.Fatal("accepted stale operator")
	}
	rollback := old
	rollback.Epoch = 3
	check(ownership.Stage(ctx, db, rollback))
	publish(rollback, "a", "back-a", advanced)
	publish(rollback, "b", "back-b", advanced)
	if err := ownership.Activate(ctx, db, scope, 2, 3, ownership.Cut{0: 0, 1: 0, 2: 0}); err == nil {
		t.Fatal("regressed barrier on rollback")
	}
	if err := ownership.Activate(ctx, db, scope, 2, 3, ownership.Cut{0: 11, 1: 8, 2: 2}); err == nil {
		t.Fatal("accepted a rollback behind a previously certified partition")
	}
	// Two independent operators race on the same expected epoch. Exactly one commits.
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Go(func() { errs <- ownership.Activate(ctx, db, scope, 2, 3, advanced) })
	}
	wg.Wait()
	close(errs)
	var successful int
	for err := range errs {
		if err == nil {
			successful++
		}
	}
	if successful != 1 {
		t.Fatalf("%d successful concurrent activations", successful)
	}
	expectActive(rollback)
}
