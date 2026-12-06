package query

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/internal/rpcaddr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func makeReplica(t *testing.T, id string, top topKFunc) pgReplica {
	t.Helper()
	ep, err := rpcaddr.Parse(worker(t, top))
	if err != nil {
		t.Fatal(err)
	}
	return pgReplica{ID: id, Instance: id + "-boot", Endpoint: ep}
}

func replicaBoard(req *workerv1.TopKRequest, replica string) *workerv1.TopKResponse {
	b := board(row{Key: "fox", Score: 9})
	b.Scope, b.ShardId, b.ReplicaId, b.InstanceId = req.Scope, "s1", replica, replica+"-boot"
	return b
}

func TestStalledReplicaLeavesTimeForIdenticalRetry(t *testing.T) {
	req := &workerv1.TopKRequest{Scope: "fabric", Tenant: proto.String("blue"), WindowMinutes: 15, K: 3, End: timestamppb.New(pinnedEnd)}
	checkRequest := func(got *workerv1.TopKRequest) {
		if !proto.Equal(req, got) {
			t.Errorf("replica request = %v, want %v", got, req)
		}
	}
	canceled := make(chan struct{})
	first := makeReplica(t, "r0", func(ctx context.Context, got *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		checkRequest(got)
		<-ctx.Done()
		close(canceled)
		return nil, status.FromContextError(ctx.Err()).Err()
	})
	second := makeReplica(t, "r1", func(_ context.Context, got *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		checkRequest(got)
		b := replicaBoard(got, "r1")
		b.Entries[0].MetadataJson = []byte(`{"class":"web"}`)
		return b, nil
	})
	g := &Gateway{slots: make(chan struct{}, maxFanout)}
	t.Cleanup(g.channels.close)
	call := &shardCall{shard: pgShard{ID: "s1", Replicas: []pgReplica{first, second}}, channels: &g.channels}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	result, err := g.gather(ctx, []workerv1.RankingWorkerClient{call}, req)
	if err != nil || len(result.Entries) != 1 || result.Entries[0].Score != 9 || call.accepted.ID != "r1" {
		t.Fatalf("result=%v accepted=%+v error=%v", result, call.accepted, err)
	}
	if got := string(result.Entries[0].Metadata.Bytes()); got != `{"class":"web"}` {
		t.Errorf("metadata after replica failover = %s", got)
	}
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("stalled RPC did not receive cancellation")
	}
}

func TestReplicaRetryPolicy(t *testing.T) {
	cases := []struct {
		name       string
		code       codes.Code
		mutate     func(*workerv1.TopKResponse)
		wantHTTP   int
		wantSecond int32
	}{
		{"primary healthy", codes.OK, nil, 200, 0},
		{"primary unavailable", codes.Unavailable, nil, 200, 1},
		{"primary deadline", codes.DeadlineExceeded, nil, 200, 1},
		{"bad request", codes.InvalidArgument, nil, 422, 0},
		{"restarted instance", codes.OK, func(b *workerv1.TopKResponse) {
			b.InstanceId = "replacement"
			b.Entries[0].Score = proto.Int64(999)
		}, 200, 1},
		{"missing instance", codes.OK, func(b *workerv1.TopKResponse) { b.InstanceId = "" }, 502, 0},
		{"wrong scope", codes.OK, func(b *workerv1.TopKResponse) { b.Scope = "other" }, 502, 0},
		{"wrong shard", codes.OK, func(b *workerv1.TopKResponse) { b.ShardId = "other" }, 502, 0},
		{"wrong replica", codes.OK, func(b *workerv1.TopKResponse) { b.ReplicaId = "r1" }, 502, 0},
		{"incorrect publication", codes.OK, func(b *workerv1.TopKResponse) { b.AsOf = timestamppb.New(pinnedEnd.Add(-time.Minute)) }, 502, 0},
		{"invalid board", codes.OK, func(b *workerv1.TopKResponse) { b.Entries[0].Score = nil }, 502, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var firstCalls, secondCalls atomic.Int32
			first := makeReplica(t, "r0", func(_ context.Context, got *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
				firstCalls.Add(1)
				if tc.code != codes.OK {
					return nil, status.Error(tc.code, "simulated error")
				}
				b := replicaBoard(got, "r0")
				if tc.mutate != nil {
					tc.mutate(b)
				}
				return b, nil
			})
			second := makeReplica(t, "r1", func(_ context.Context, got *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
				secondCalls.Add(1)
				return replicaBoard(got, "r1"), nil
			})
			g := &Gateway{slots: make(chan struct{}, maxFanout)}
			t.Cleanup(g.channels.close)
			req := &workerv1.TopKRequest{Scope: "fabric", End: timestamppb.New(pinnedEnd), WindowMinutes: 5, K: 2}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			call := &shardCall{shard: pgShard{ID: "s1", Replicas: []pgReplica{first, second}}, channels: &g.channels}
			result, err := g.gather(ctx, []workerv1.RankingWorkerClient{call}, req)
			gotHTTP := http.StatusOK
			var workerErr *workerError
			if errors.As(err, &workerErr) {
				gotHTTP = workerErr.status
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if gotHTTP != tc.wantHTTP || firstCalls.Load() != 1 || secondCalls.Load() != tc.wantSecond {
				t.Fatalf("HTTP=%d first=%d second=%d error=%v", gotHTTP, firstCalls.Load(), secondCalls.Load(), err)
			}
			if gotHTTP == http.StatusOK && (len(result.Entries) != 1 || result.Entries[0].Score != 9) {
				t.Fatalf("returned a board more than once: %v", result)
			}
		})
	}
}

func TestReplacedInstanceWithoutSiblingIsUnavailable(t *testing.T) {
	first := makeReplica(t, "r0", func(_ context.Context, got *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		board := replicaBoard(got, "r0")
		board.InstanceId = "replacement"
		return board, nil
	})
	var channels replicaChannels
	t.Cleanup(channels.close)
	call := &shardCall{shard: pgShard{ID: "s1", Replicas: []pgReplica{first}}, channels: &channels}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	response, err := call.TopK(ctx, &workerv1.TopKRequest{Scope: "fabric", End: timestamppb.New(pinnedEnd)})
	if response != nil || status.Code(err) != codes.Unavailable || call.accepted.ID != "" {
		t.Fatalf("stale instance returned response=%v, err=%v, accepted=%+v", response, err, call.accepted)
	}
}

func TestContributorsAcrossReplicaLeaseChanges(t *testing.T) {
	replica := pgReplica{ID: "r1", Instance: "first"}
	calls := []shardCall{{shard: pgShard{ID: "s1", Replicas: []pgReplica{{ID: "r0", Instance: "other"}, replica}}, accepted: replica}}
	current := []pgShard{{ID: "s1", Replicas: []pgReplica{replica}}}
	if !sameContributors(calls, current) {
		t.Fatal("failed sibling invalidated an accepted board")
	}
	current[0].Replicas[0].Instance = "second"
	if sameContributors(calls, current) {
		t.Fatal("replica takeover should invalidate its predecessor's result")
	}
}

func TestChannelCacheDrainsAnActiveAttempt(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	replica := makeReplica(t, "r0", func(ctx context.Context, got *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		close(entered)
		select {
		case <-release:
			return replicaBoard(got, "r0"), nil
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	})
	var channels replicaChannels
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	req := &workerv1.TopKRequest{Scope: "fabric", End: timestamppb.New(pinnedEnd)}
	done := make(chan error, 1)
	go func() {
		_, err := channels.call(ctx, replica.Endpoint, req)
		done <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("attempt did not reach worker")
	}
	channels.close()
	if _, err := channels.call(ctx, replica.Endpoint, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("new call on closed cache: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("shutdown interrupted an in-flight call: %v", err)
	}
}
