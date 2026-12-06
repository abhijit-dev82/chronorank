package main

import (
	"context"
	"errors"
	"math"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestWorkerTopKOverGRPC(t *testing.T) {
	end := time.Date(2026, 6, 9, 11, 0, 0, 0, time.UTC)
	rank := testRanker(t, "minute", nil, func() time.Time { return end })
	metadata, err := chronorank.ParseMetadata([]byte(`{"cluster":"east","interface":9007199254740993}`))
	if err != nil {
		t.Fatal(err)
	}
	events := []chronorank.WindowEvent[int64]{
		{At: end.Add(-time.Minute), Group: "", Key: "a", Score: math.MaxInt64, Metadata: metadata},
		{At: end.Add(-time.Minute), Group: "", Key: "b", Score: 0},
		{At: end.Add(-time.Minute), Group: "blue", Key: "b", Score: 0},
	}
	if _, err := rank.WriteBatch(events); err != nil {
		t.Fatal(err)
	}
	if err := rank.Publish(end); err != nil {
		t.Fatal(err)
	}
	var ready atomic.Bool
	reg, err := newWorkerRegistration("grpc://127.0.0.1:9090", workerIdentity{scope: "fabric-a", shardID: "flows", replicaID: "worker-1"}, "grpc://127.0.0.1:9091", "test-token")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.conn.Close() })
	server, err := newRPCServer(rank, &ready, "json:packets", reg.workerIdentity, "", "")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	cc, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	client := workerv1.NewRankingWorkerClient(cc)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	q := &workerv1.TopKRequest{End: timestamppb.New(end), WindowMinutes: 5, K: 1}
	if _, err := client.TopK(ctx, q); status.Code(err) != codes.Unavailable {
		t.Fatalf("rebuilding: %v", err)
	}
	ready.Store(true)
	rows, err := client.TopK(ctx, q)
	if err != nil || len(rows.GetEntries()) != 1 || rows.GetEntries()[0].GetKey() != "a" || rows.GetEntries()[0].GetScore() != math.MaxInt64 || !rows.AsOf.AsTime().Equal(end) || rows.MetricId != "json:packets" {
		t.Fatalf("scope board: %v, %v", rows, err)
	}
	if rows.Scope != reg.scope || rows.ShardId != reg.shardID || rows.ReplicaId != reg.replicaID || rows.InstanceId != reg.instanceID {
		t.Fatalf("reply to unscoped request did not identify the serving replica: %v", rows)
	}
	if got := string(rows.Entries[0].MetadataJson); got != string(metadata.Bytes()) {
		t.Errorf("wire metadata for winning entry = %q, want %q", got, metadata.Bytes())
	}
	q.Tenant = proto.String("blue")
	q.Scope = "fabric-a"
	rows, err = client.TopK(ctx, q)
	if err != nil || len(rows.GetEntries()) != 1 || rows.Entries[0].GetKey() != "b" || rows.Entries[0].Score == nil || rows.Entries[0].GetScore() != 0 {
		t.Fatalf("tenant board: %v, %v", rows, err)
	}
	if len(rows.Entries[0].MetadataJson) != 0 {
		t.Errorf("entry without metadata carried %q", rows.Entries[0].MetadataJson)
	}
	q.Tenant = proto.String("missing")
	rows, err = client.TopK(ctx, q)
	if err != nil || len(rows.Entries) != 0 {
		t.Fatalf("empty board: %v, %v", rows, err)
	}
	for _, tc := range []struct {
		name string
		edit func(*workerv1.TopKRequest)
		code codes.Code
	}{
		{"missing end", func(q *workerv1.TopKRequest) { q.End = nil }, codes.InvalidArgument},
		{"wrong scope", func(q *workerv1.TopKRequest) { q.Scope = "fabric-b" }, codes.FailedPrecondition},
		{"invalid end", func(q *workerv1.TopKRequest) { q.End.Seconds = math.MaxInt64 }, codes.InvalidArgument},
		{"fractional minute", func(q *workerv1.TopKRequest) { q.End.Nanos = 5 }, codes.InvalidArgument},
		{"past end", func(q *workerv1.TopKRequest) { q.End = timestamppb.New(end.Add(-time.Minute)) }, codes.Unavailable},
		{"empty tenant", func(q *workerv1.TopKRequest) { q.Tenant = proto.String("") }, codes.InvalidArgument},
		{"zero window", func(q *workerv1.TopKRequest) { q.WindowMinutes = 0 }, codes.InvalidArgument},
		{"overflow window", func(q *workerv1.TopKRequest) { q.WindowMinutes = math.MaxInt64 }, codes.InvalidArgument},
		{"unsupported window", func(q *workerv1.TopKRequest) { q.WindowMinutes = 7 }, codes.InvalidArgument},
		{"zero limit", func(q *workerv1.TopKRequest) { q.K = 0 }, codes.InvalidArgument},
		{"excessive limit", func(q *workerv1.TopKRequest) { q.K = 101 }, codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := proto.Clone(q).(*workerv1.TopKRequest)
			tc.edit(req)
			if _, err := client.TopK(ctx, req); status.Code(err) != tc.code {
				t.Fatalf("status = %v; want %s", err, tc.code)
			}
		})
	}
}

func TestWorkerGRPCListenerLifecycle(t *testing.T) {
	started := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exited := make(chan error, 1)
	go func() {
		exited <- serveWorker(ctx, &http.Server{Addr: "127.0.0.1:0"}, grpc.NewServer(), "127.0.0.1:0", func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	select {
	case <-started:
	case err := <-exited:
		t.Fatalf("startup: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("worker failed to start")
	}
	cancel()
	select {
	case err := <-exited:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not exit after cancellation")
	}

	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	err = serveWorker(context.Background(), &http.Server{Addr: "127.0.0.1:0"}, grpc.NewServer(), occupied.Addr().String(), func(context.Context) error { t.Error("started recovery after a failed RPC bind"); return nil })
	if err == nil {
		t.Error("RPC bind failure did not stop startup")
	}
}
