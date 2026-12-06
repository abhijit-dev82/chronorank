package query

import (
	"context"
	"crypto/rand"
	"os"
	"sync"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Two independent connection pools exercise the same transaction boundaries
// as two query pods. The test owns one random scope in the supplied database.
func TestPostgresRegistryLeases(t *testing.T) {
	dsn := os.Getenv("CHRONORANK_TEST_DSN")
	if dsn == "" {
		t.Skip("set CHRONORANK_TEST_DSN to exercise the shared registry")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const ttl = time.Minute
	var stores [2]*pgStore
	var errs [2]error
	var wg sync.WaitGroup
	for i := range stores {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			stores[i], errs[i] = openPGStore(ctx, dsn, ttl)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
		defer stores[i].close()
	}
	a, b := stores[0], stores[1]
	scope := "lease-test-" + rand.Text()
	defer func() {
		_, _ = a.db.Exec("DELETE FROM chronorank_registry.shards WHERE scope=$1", scope)
		_, _ = a.db.Exec("DELETE FROM chronorank_registry.scopes WHERE scope=$1", scope)
	}()

	beat := func(s *pgStore, shard, replica, instance, endpoint string, ready bool) error {
		r, err := s.heartbeat(ctx, &workerv1.HeartbeatRequest{
			Scope: scope, ShardId: shard, ReplicaId: replica, InstanceId: instance, Endpoint: endpoint, Ready: ready,
		})
		if err == nil && r.GetLeaseMillis() != ttl.Milliseconds() {
			t.Errorf("lease = %d ms", r.GetLeaseMillis())
		}
		return err
	}
	check := func(err error, want codes.Code) {
		t.Helper()
		if status.Code(err) != want {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	snap := func(n int) (int64, []pgShard) {
		t.Helper()
		rev, shards, err := b.snapshot(ctx, scope)
		if err != nil || len(shards) != n {
			t.Fatalf("snapshot = %d, %+v, %v; want %d shards", rev, shards, err, n)
		}
		return rev, shards
	}
	expire := func(shard, replica string) {
		t.Helper()
		_, err := a.db.ExecContext(ctx, `UPDATE chronorank_registry.replicas SET expires_at=statement_timestamp()
			WHERE scope=$1 AND shard_id=$2 AND replica_id=$3`, scope, shard, replica)
		if err != nil {
			t.Fatal(err)
		}
	}
	retire := func(shard, instance string) error {
		_, err := b.retire(ctx, &workerv1.RetireRequest{Scope: scope, ShardId: shard, InstanceId: instance})
		return err
	}
	const first, second = "grpcs://worker-a.example.:5000", "grpcs://worker-b.example:5000"
	snap(0)
	// Concurrent first writes for the same incarnation slot must grant one lease.
	for i := range stores {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = beat(stores[i], "shard-x", "replica-a", []string{"boot-0", "boot-1"}[i], first, true)
		}(i)
	}
	wg.Wait()
	if !(errs[0] == nil && status.Code(errs[1]) == codes.AlreadyExists ||
		errs[1] == nil && status.Code(errs[0]) == codes.AlreadyExists) {
		t.Fatalf("concurrent claims = %v", errs)
	}
	initial, shards := snap(1)
	if len(shards[0].Replicas) != 1 || shards[0].Replicas[0].ID != "replica-a" {
		t.Fatalf("first membership = %+v", shards)
	}
	owner := shards[0].Replicas[0].Instance
	check(beat(b, "shard-x", "replica-b", "boot-b", second, false), codes.OK)
	check(beat(a, "bad-shard", "replica-c", "boot-c", "grpc://WORKER-A.EXAMPLE:5000", true), codes.AlreadyExists)
	check(beat(a, "shard-x", "", "boot-old", second, true), codes.InvalidArgument)
	initial2, shards := snap(1)
	if initial2 != initial || len(shards[0].Replicas) != 1 {
		t.Fatalf("unready or conflicting registration changed routing: %+v", shards)
	}
	check(beat(a, "shard-x", "replica-b", "boot-b", second, true), codes.OK)
	rev, shards := snap(1)
	if rev != initial || len(shards[0].Replicas) != 2 || shards[0].Replicas[0].ID != "replica-a" || shards[0].Replicas[1].ID != "replica-b" {
		t.Fatalf("ready replica order/revision = %d %+v", rev, shards)
	}
	check(retire("shard-x", ""), codes.FailedPrecondition)
	check(retire("shard-x", owner), codes.FailedPrecondition)
	expire("shard-x", "replica-a")
	check(beat(b, "shard-x", "replica-a", "replacement", first, true), codes.OK)
	check(beat(a, "shard-x", "replica-a", owner, first, true), codes.AlreadyExists)
	check(retire("shard-x", owner), codes.FailedPrecondition)
	expire("shard-x", "replica-a")
	expire("shard-x", "replica-b")
	rev, shards = snap(1)
	if rev != initial || len(shards[0].Replicas) != 0 {
		t.Fatalf("expired replicas dropped a required shard: %d, %+v", rev, shards)
	}
	check(retire("shard-x", ""), codes.OK)
	snap(0)
	check(beat(a, "shard-x", "replica-a", "boot-new", first, true), codes.OK)
	if rev, _ := snap(1); rev <= initial {
		t.Fatalf("retirement and recreation reused revision %d", rev)
	}
	check(retire("shard-x", "boot-new"), codes.OK)
	snap(0)

	// Pin this pool to a single backend and simulate a read-only promotion
	// target. Even an unknown scope must fail closed instead of returning 404.
	b.db.SetMaxOpenConns(1)
	if _, err := b.db.ExecContext(ctx, "SET default_transaction_read_only=on"); err != nil {
		t.Fatal(err)
	}
	check(b.ping(ctx), codes.Unavailable)
	_, _, err := b.snapshot(ctx, scope)
	check(err, codes.Unavailable)
}
