package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/internal/query"
	"github.com/abhijit-dev82/chronorank/services/registryclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const testToken = "registry-integration-test"

type scopeWorker struct {
	workerv1.UnimplementedRankingWorkerServer
	scope, key string
	score      int64
	calls      atomic.Int32
}

func (w *scopeWorker) TopK(_ context.Context, req *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
	w.calls.Add(1)
	if req.Scope != w.scope || req.WindowMinutes != 15 || req.K != 2 {
		return nil, status.Error(codes.InvalidArgument, "wrong scope, window or k")
	}
	return &workerv1.TopKResponse{AsOf: req.End, MetricId: "events", Entries: []*workerv1.RankEntry{{Key: &w.key, Score: &w.score}}}, nil
}

func startTestRPC(t *testing.T, server *grpc.Server) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(l) }()
	t.Cleanup(server.Stop)
	return "grpc://" + l.Addr().String()
}

func startScopeWorker(t *testing.T, scope, id string, score int64) (*scopeWorker, *workerv1.HeartbeatRequest) {
	t.Helper()
	w := &scopeWorker{scope: scope, key: id, score: score}
	s := grpc.NewServer()
	workerv1.RegisterRankingWorkerServer(s, w)
	return w, &workerv1.HeartbeatRequest{Scope: scope, ShardId: id, InstanceId: id + "-process", Endpoint: startTestRPC(t, s), Ready: true}
}

type registryFixture struct {
	workerClient workerv1.ShardRegistryClient
	endpoint     string
	http         *httptest.Server
	stop         func()
}

func registryClient(t *testing.T, endpoint, token string) workerv1.ShardRegistryClient {
	t.Helper()
	conn, err := registryclient.Dial(endpoint, token)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return workerv1.NewShardRegistryClient(conn)
}

func startRegistry(t *testing.T, stateFile string, ttl time.Duration) *registryFixture {
	t.Helper()
	g, err := query.NewDynamic(stateFile, ttl, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return serveTestGateway(t, g)
}

func serveTestGateway(t *testing.T, g *query.Gateway) *registryFixture {
	t.Helper()
	s, err := registryServer(g, testToken, "", "")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := startTestRPC(t, s)
	h := httptest.NewServer(g)
	stop := sync.OnceFunc(func() {
		h.Close()
		s.Stop()
		if err := g.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return &registryFixture{registryClient(t, endpoint, testToken), endpoint, h, stop}
}

func (f *registryFixture) renew(t *testing.T, req *workerv1.HeartbeatRequest) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	resp, err := f.workerClient.Heartbeat(ctx, req)
	if err != nil || resp.GetLeaseMillis() <= 0 {
		t.Fatalf("heartbeat %s/%s = %v, %v", req.Scope, req.ShardId, resp, err)
	}
}

func (f *registryFixture) checkTop(t *testing.T, scope string, wantStatus int, want ...chronorank.RankEntry[int64]) {
	t.Helper()
	resp, err := f.http.Client().Get(f.http.URL + "/v1/top?scope=" + url.QueryEscape(scope) + "&window=15m&k=2")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result struct {
		Entries []chronorank.RankEntry[int64]
		Error   string
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != wantStatus || !slices.Equal(result.Entries, want) {
		t.Fatalf("scope %s: HTTP %d %+v, want %d %v", scope, resp.StatusCode, result, wantStatus, want)
	}
}

func TestWorkerRegistrationRoutesHTTPQueries(t *testing.T) {
	state := filepath.Join(t.TempDir(), "members.json")
	f := startRegistry(t, state, time.Minute)
	w1, a := startScopeWorker(t, "blue", "a", 12)
	w2, b := startScopeWorker(t, "blue", "b", 15)
	w3, c := startScopeWorker(t, "green", "c", 99)
	wrongToken := registryClient(t, f.endpoint, "wrong")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := wrongToken.Heartbeat(ctx, a); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthorized heartbeat: %v", err)
	}
	f.checkTop(t, "blue", http.StatusNotFound)
	a.Ready = false
	for _, req := range []*workerv1.HeartbeatRequest{a, b, c} {
		f.renew(t, req)
	}
	type row = chronorank.RankEntry[int64]
	topA, topB, topC := row{Key: "a", Score: 12}, row{Key: "b", Score: 15}, row{Key: "c", Score: 99}
	f.checkTop(t, "blue", http.StatusServiceUnavailable)
	f.checkTop(t, "green", http.StatusOK, topC)
	a.Ready = true
	f.renew(t, a)
	f.checkTop(t, "blue", http.StatusOK, topB, topA)
	if w1.calls.Load() != 1 || w2.calls.Load() != 1 || w3.calls.Load() != 1 {
		t.Fatalf("queries leaked or duplicated across scopes: a=%d b=%d c=%d", w1.calls.Load(), w2.calls.Load(), w3.calls.Load())
	}

	f.stop()
	f = startRegistry(t, state, time.Minute)
	f.checkTop(t, "blue", http.StatusServiceUnavailable)
	f.renew(t, a)
	f.checkTop(t, "blue", http.StatusServiceUnavailable)
	f.renew(t, b)
	f.checkTop(t, "blue", http.StatusOK, topB, topA)

	retire := &workerv1.RetireRequest{Scope: b.Scope, ShardId: b.ShardId, InstanceId: b.InstanceId}
	if _, err := registryClient(t, f.endpoint, "wrong").Retire(ctx, retire); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthorized retirement: %v", err)
	}
	if _, err := f.workerClient.Retire(ctx, retire); err != nil {
		t.Fatal(err)
	}
	f.checkTop(t, "blue", http.StatusOK, topA)
	f.checkTop(t, "unknown", http.StatusNotFound)
}

func TestExpiredLeaseStillRequiresTheShard(t *testing.T) {
	const ttl = 50 * time.Millisecond
	state := filepath.Join(t.TempDir(), "members.json")
	f := startRegistry(t, state, ttl)
	_, a := startScopeWorker(t, "blue", "a", 12)
	_, b := startScopeWorker(t, "blue", "b", 15)
	f.renew(t, a)
	time.Sleep(ttl) // The gateway granted this lease before returning from Heartbeat.
	f.checkTop(t, "blue", http.StatusServiceUnavailable)
	f.renew(t, b)
	f.checkTop(t, "blue", http.StatusServiceUnavailable)

	t.Setenv(registryclient.TokenEnv, testToken)
	if err := retire(t.Context(), []string{"-registry", f.endpoint, "-scope", a.Scope, "-shard-id", a.ShardId}); err != nil {
		t.Fatal(err)
	}
	// Verify retirement survived restart. Give the positive assertion a long lease.
	f.stop()
	f = startRegistry(t, state, time.Minute)
	f.renew(t, b)
	f.checkTop(t, "blue", http.StatusOK, chronorank.RankEntry[int64]{Key: "b", Score: 15})
}
