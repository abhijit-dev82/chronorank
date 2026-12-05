package main

import (
	"context"
	"net"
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

func TestWorkerRegistrationLifecycle(t *testing.T) {
	server := grpc.NewServer()
	stub := &testRegistry{heartbeats: make(chan *workerv1.HeartbeatRequest, 10)}
	workerv1.RegisterShardRegistryServer(server, stub)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(l) }()
	defer server.Stop()
	endpoint := "grpc://127.0.0.1:9091"
	gateway := "grpc://" + l.Addr().String()
	r, err := newWorkerRegistration(gateway, "test-scope", "shard-01", endpoint, "worker-token")
	if err != nil {
		t.Fatal(err)
	}
	defer r.conn.Close()
	replacement, err := newWorkerRegistration(gateway, "test-scope", "shard-01", endpoint, "worker-token")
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
				req.Endpoint != endpoint || req.InstanceId != r.instanceID {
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

func TestWorkerRegistrationConfig(t *testing.T) {
	const registry = "grpc://127.0.0.1:9090"
	const worker = "grpc://127.0.0.1:9091"
	r, err := newWorkerRegistration("", "", "", "", "present-but-unused")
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
		if r, err := newWorkerRegistration(tc[0], tc[1], tc[2], tc[3], tc[4]); err == nil {
			r.conn.Close()
			t.Fatalf("accepted invalid registration %q", tc)
		}
	}
}
