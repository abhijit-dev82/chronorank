package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/internal/query"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Each replica serves the same leaderboard as its sibling, but identifies its
// own process. A duplicate contribution would yield duplicate ranking keys.
type replicaServer struct {
	workerv1.UnimplementedRankingWorkerServer
	member   *workerv1.HeartbeatRequest
	key      string
	score    int64
	rpc      *grpc.Server
	calls    atomic.Int32
	end      atomic.Int64
	failNext atomic.Bool
	entered  chan struct{}
}

func (w *replicaServer) TopK(ctx context.Context, req *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
	w.calls.Add(1)
	w.end.Store(req.GetEnd().GetSeconds())
	if req.Scope != w.member.Scope || req.WindowMinutes != 15 || req.K != 2 {
		return nil, status.Error(codes.InvalidArgument, "unexpected query")
	}
	if w.failNext.Swap(false) {
		close(w.entered)
		<-ctx.Done() // Stopping the gRPC server breaks this in-flight request.
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return &workerv1.TopKResponse{
		Scope: w.member.Scope, ShardId: w.member.ShardId, ReplicaId: w.member.ReplicaId,
		InstanceId: w.member.InstanceId, AsOf: req.End, MetricId: "bytes",
		Entries: []*workerv1.RankEntry{{Key: &w.key, Score: &w.score}},
	}, nil
}

func startReplica(t *testing.T, scope, shard, replica, key string, score int64) *replicaServer {
	t.Helper()
	w := &replicaServer{
		member: &workerv1.HeartbeatRequest{Scope: scope, ShardId: shard, ReplicaId: replica, InstanceId: rand.Text(), Ready: true},
		key:    key, score: score, rpc: grpc.NewServer(), entered: make(chan struct{}),
	}
	workerv1.RegisterRankingWorkerServer(w.rpc, w)
	w.member.Endpoint = startTestRPC(t, w.rpc)
	return w
}

func TestSharedRegistryReplicaFailover(t *testing.T) {
	dsn := os.Getenv("CHRONORANK_TEST_DSN")
	if dsn == "" {
		t.Skip("set CHRONORANK_TEST_DSN to run the cross-gateway PostgreSQL test")
	}
	startGateway := func() *registryFixture {
		g, err := query.NewShared(t.Context(), dsn, time.Minute, 4*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return serveTestGateway(t, g)
	}
	g1, g2 := startGateway(), startGateway()
	scope := "ha-test-" + rand.Text()
	t.Cleanup(func() {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Error(err)
			return
		}
		defer db.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, statement := range []string{
			"DELETE FROM chronorank_registry.shards WHERE scope IN ($1,$2)",
			"DELETE FROM chronorank_registry.scopes WHERE scope IN ($1,$2)",
		} {
			if _, err := db.ExecContext(ctx, statement, scope, scope+"-other"); err != nil {
				t.Error(err)
				return
			}
		}
	})
	a0 := startReplica(t, scope, "flows-a", "0", "amber", 19)
	a1 := startReplica(t, scope, "flows-a", "1", "amber", 19)
	b0 := startReplica(t, scope, "flows-b", "0", "green", 30)
	b1 := startReplica(t, scope, "flows-b", "1", "green", 30)
	unrelated := startReplica(t, scope+"-other", "flows-c", "0", "outside", 999)
	for _, w := range []*replicaServer{a0, a1, b0, b1, unrelated} {
		g1.renew(t, w.member)
	}

	want := []chronorank.RankEntry[int64]{{Key: "green", Score: 30}, {Key: "amber", Score: 19}}
	g2.checkTop(t, scope, 200, want...)
	if a0.calls.Load() != 1 || b0.calls.Load() != 1 || a1.calls.Load() != 0 || b1.calls.Load() != 0 {
		t.Fatal("healthy query must contact exactly one replica per logical shard")
	}
	// Kill the gateway that accepted every registration. No worker re-registers.
	g1.stop()
	// Kill A/0 after it has received the query, before it can return a board.
	a0.failNext.Store(true)
	stopped := make(chan struct{})
	go func() {
		select {
		case <-a0.entered:
			a0.rpc.Stop()
		case <-t.Context().Done():
		}
		close(stopped)
	}()
	g2.checkTop(t, scope, 200, want...)
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("primary replica did not receive the failover query")
	}
	if a0.calls.Load() != 2 || a1.calls.Load() != 1 || b0.calls.Load() != 2 || b1.calls.Load() != 0 || unrelated.calls.Load() != 0 {
		t.Fatalf("unexpected replica call counts A=%d/%d B=%d/%d other=%d", a0.calls.Load(), a1.calls.Load(), b0.calls.Load(), b1.calls.Load(), unrelated.calls.Load())
	}
	if a0.end.Load() != a1.end.Load() || a1.end.Load() != b0.end.Load() {
		t.Fatal("failover changed the requested publication minute")
	}
	t.Log("gateway 1 stopped; gateway 2 retried flows-a/0 -> flows-a/1, accepted flows-b/0 once; HTTP 200: green=30, amber=19")
	a1.rpc.Stop()
	g2.checkTop(t, scope, 503)
	t.Log("both flows-a replicas unavailable; HTTP 503, no partial board")
}
