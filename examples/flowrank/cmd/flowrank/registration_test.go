package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type testRegistry struct {
	workerv1.UnimplementedShardRegistryServer
	heartbeats chan *workerv1.HeartbeatRequest
	calls      atomic.Int32
}

func (reg *testRegistry) Heartbeat(ctx context.Context, req *workerv1.HeartbeatRequest) (*workerv1.HeartbeatResponse, error) {
	auth := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(auth) != 1 || auth[0] != "Bearer worker-token" {
		return nil, status.Error(codes.Unauthenticated, "missing worker credentials")
	}
	call := reg.calls.Add(1)
	reg.heartbeats <- req
	if call == 3 {
		return nil, status.Error(codes.Unavailable, "registry restarting")
	}
	return &workerv1.HeartbeatResponse{LeaseMillis: 3000}, nil
}

func startTestRegistry(t *testing.T) (*testRegistry, string) {
	t.Helper()
	server := grpc.NewServer()
	stub := &testRegistry{heartbeats: make(chan *workerv1.HeartbeatRequest, 10)}
	workerv1.RegisterShardRegistryServer(server, stub)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(l) }()
	t.Cleanup(server.Stop)
	return stub, "grpc://" + l.Addr().String()
}

func TestWorkerRegistrationLifecycle(t *testing.T) {
	stub, gateway := startTestRegistry(t)
	endpoint := "grpc://127.0.0.1:9091"
	id := workerIdentity{scope: "test-scope", shardID: "shard-01", replicaID: "replica-0"}
	r, err := newWorkerRegistration(gateway, id, endpoint, "worker-token")
	if err != nil {
		t.Fatal(err)
	}
	defer r.conn.Close()
	replacement, err := newWorkerRegistration(gateway, id, endpoint, "worker-token")
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.conn.Close()
	if r.instanceID == "" || r.instanceID == replacement.instanceID {
		t.Fatal("each process needs its own instance ID")
	}
	caughtUp := make(chan struct{})
	stop := r.start(context.Background(), caughtUp)
	defer stop()

	expect := func(ready bool) {
		t.Helper()
		select {
		case req := <-stub.heartbeats:
			if req.GetReady() != ready || req.Scope != "test-scope" || req.ShardId != "shard-01" ||
				req.Endpoint != endpoint || req.InstanceId != r.instanceID || req.ReplicaId != id.replicaID {
				t.Fatalf("heartbeat: got %v, want ready=%t and configured identity", req, ready)
			}
		case <-time.After(4 * time.Second):
			t.Fatal("heartbeat did not arrive")
		}
	}
	expect(false)
	close(caughtUp)
	expect(true)
	expect(true) // Renewal attempted while the registry is down.
	expect(true) // The same process reconnects under its existing identity.
	stop()
	expect(false) // Shutdown leaves the shard required but unavailable.
}

func TestHAProbeRequiresReadyLease(t *testing.T) {
	_, gateway := startTestRegistry(t)
	r, err := newWorkerRegistration(gateway, workerIdentity{scope: "scope", shardID: "s1", replicaID: "a"}, "grpc://127.0.0.1:9091", "worker-token")
	if err != nil {
		t.Fatal(err)
	}
	defer r.conn.Close()
	var recovered atomic.Bool
	recovered.Store(true)
	handler := workerHandler(nil, &recovered, "", r)
	check := func(want int) {
		t.Helper()
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != want {
			t.Fatalf("GET /readyz: %d, want %d", rec.Code, want)
		}
	}
	beat := func(ready bool, want codes.Code) {
		t.Helper()
		if _, err := r.heartbeat(t.Context(), ready); status.Code(err) != want {
			t.Fatalf("heartbeat %t: %v, want %v", ready, err, want)
		}
	}
	check(503) // Recovery finished but no registration has been acknowledged.
	beat(false, codes.OK)
	check(503)
	beat(true, codes.OK)
	check(200)
	beat(true, codes.Unavailable) // Third RPC fails in the stub.
	check(503)
	beat(true, codes.OK)
	check(200)
	expired := time.Now().Add(-time.Nanosecond)
	r.readyLeaseEnds.Store(&expired)
	check(503)
	beat(true, codes.OK)
	recovered.Store(false)
	check(503)
}

func TestWorkerRegistrationConfig(t *testing.T) {
	const registry = "grpc://127.0.0.1:9090"
	const worker = "grpc://127.0.0.1:9091"
	r, err := newWorkerRegistration("", workerIdentity{}, "", "present-but-unused")
	if err != nil || r != nil {
		t.Fatalf("static configuration = %v, %v", r, err)
	}
	for _, tc := range [][5]string{
		{"", "scope", "shard", worker, "token"},
		{registry, "", "shard", worker, "token"},
		{registry, "scope", "", worker, "token"},
		{registry, "scope", "shard", "", "token"},
		{registry, "scope", "shard", worker, ""},
		{registry, " padded", "shard", worker, "token"},
		{registry, "scope", "padded ", worker, "token"},
		{registry, "scope", strings.Repeat("a", 257), worker, "token"},
		{registry, "bad\x1fscope", "shard", worker, "token"},
		{registry, string([]byte{0xff}), "shard", worker, "token"},
		{registry, "scope", "shard", "http://127.0.0.1:9091", "token"},
	} {
		if r, err := newWorkerRegistration(tc[0], workerIdentity{scope: tc[1], shardID: tc[2]}, tc[3], tc[4]); err == nil {
			r.conn.Close()
			t.Fatalf("accepted invalid registration %q", tc)
		}
	}
	if _, err := newWorkerRegistration("", workerIdentity{replicaID: "warm"}, "", ""); err == nil {
		t.Fatal("accepted a replica ID without registration")
	}
	if _, err := newWorkerRegistration(registry, workerIdentity{scope: "s", shardID: "a", replicaID: " padded"}, worker, "token"); err == nil {
		t.Fatal("accepted invalid replica ID")
	}
	legacy, err := newWorkerRegistration(registry, workerIdentity{scope: "s", shardID: "a"}, worker, "token")
	if err != nil {
		t.Fatalf("single-instance registration requires no replica ID: %v", err)
	}
	legacy.conn.Close()
}
