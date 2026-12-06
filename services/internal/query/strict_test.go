package query

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fixtureAuthority struct {
	mu         sync.Mutex
	m          ownership.Manifest
	cut        readcut.Publication
	shards     []pgShard
	epoch, rev int64
	offline    bool
}

func (f *fixtureAuthority) route(context.Context, string, time.Time) (int64, int64, []pgShard, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offline {
		return 0, 0, nil, errors.New("offline")
	}
	return f.epoch, f.rev, f.shards, nil
}
func (f *fixtureAuthority) manifest(context.Context, string, int64) (ownership.Manifest, error) {
	return f.m, nil
}
func (f *fixtureAuthority) publication(_ context.Context, scope, id string) (readcut.Publication, error) {
	if id != f.cut.ID() || scope != f.cut.Scope {
		return readcut.Publication{}, readcut.ErrUnknown
	}
	return f.cut, nil
}

func TestStrictOwnerRoutingRevisionAndCoverage(t *testing.T) {
	end := time.Now().UTC().Truncate(time.Minute)
	f := &fixtureAuthority{m: ownership.Manifest{Scope: "scope", Epoch: 1, Topic: "source", Owners: []string{"a", "b"}}, epoch: 1, rev: 4}
	f.cut = readcut.Publication{Scope: "scope", Epoch: 1, Topic: "source", Metric: "bytes", Offsets: ownership.Cut{0: 0, 1: 0}, Start: end.Add(-15 * time.Minute), End: end, Watermark: end, Expires: end.Add(time.Hour)}
	g := &Gateway{strict: newStrictGateway(f), now: time.Now, timeout: time.Second, slots: make(chan struct{}, 8)}
	defer g.channels.close()
	key := "low"
	owner := f.m.Owner("", key)
	var first, other, success atomic.Int64
	var mutate atomic.Int32
	var revisionOK atomic.Bool
	for _, id := range []string{"a", "b"} {
		id := id
		var reps []pgReplica
		if id == owner {
			reps = append(reps, makeReplica(t, "r0", func(_ context.Context, q *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
				first.Add(1)
				revisionOK.Store(q.Revision == f.cut.ID())
				return nil, status.Error(codes.FailedPrecondition, "replica lagging")
			}))
		}
		reps = append(reps, makeReplica(t, "r1", func(_ context.Context, q *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
			if q.Revision != f.cut.ID() || q.OwnershipEpoch != 1 {
				t.Errorf("unpinned RPC %v", q)
			}
			if id != owner {
				other.Add(1)
			} else {
				success.Add(1)
			}
			f.mu.Lock()
			switch mutate.Swap(0) {
			case 1:
				f.epoch++
			case 2:
				f.offline = true
			}
			f.mu.Unlock()
			res := &workerv1.TopKResponse{Revision: q.Revision, OwnershipEpoch: 1, Complete: true, Scope: q.Scope, ShardId: id, ReplicaId: "r1", InstanceId: "r1-boot", MetricId: "bytes", AsOf: q.End}
			return res, nil
		}))
		f.shards = append(f.shards, pgShard{ID: id, Replicas: reps})
	}
	s := httptest.NewServer(g)
	defer s.Close()
	path := "?scope=scope&window=5m&revision=" + f.cut.ID()
	checkHTTP(t, s, "GET", "/v2/point"+path+"&key="+key, 200)
	if first.Load() != 1 || other.Load() != 0 || success.Load() != 1 || !revisionOK.Load() {
		t.Fatalf("point calls first=%d owner=%d other=%d", first.Load(), success.Load(), other.Load())
	}
	checkHTTP(t, s, "GET", "/v2/top"+path, 200)
	if first.Load() != 2 || success.Load() != 2 || other.Load() != 1 {
		t.Fatal("top did not visit each owner once with warm retry")
	}
	checkHTTP(t, s, "GET", "/v2/top"+path+"&end="+end.Add(time.Minute).Format(time.RFC3339), 409)
	checkHTTP(t, s, "GET", "/v2/top"+path+"&end="+end.Add(-14*time.Minute).Format(time.RFC3339), 410)
	mutate.Store(2)
	checkHTTP(t, s, "GET", "/v2/top"+path, 503)
	f.mu.Lock()
	f.offline = false
	f.mu.Unlock()
	mutate.Store(1)
	checkHTTP(t, s, "GET", "/v2/point"+path+"&key="+key, 503)
	checkHTTP(t, s, "GET", "/v2/top"+path, 409)
	f.mu.Lock()
	f.epoch = 1
	f.shards = f.shards[:1]
	f.mu.Unlock()
	checkHTTP(t, s, "GET", "/v2/top"+path, 503)
}

func TestStrictBoundedAdmission(t *testing.T) {
	g := &Gateway{strict: newStrictGateway(nil), now: time.Now, timeout: time.Second}
	for i := 0; i < cap(g.strict.admission); i++ {
		g.strict.admission <- struct{}{}
	}
	r := httptest.NewRecorder()
	g.ServeHTTP(r, httptest.NewRequest("GET", "/v2/top?scope=a&revision=x&window=1m", nil))
	if r.Code != 429 {
		t.Fatal(r.Code)
	}
}

func TestQueuedShardCallsAreFIFOAfterCancellation(t *testing.T) {
	var l rpcLimiter
	for range maxFanout {
		if err := l.acquire(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	order := make(chan int, 3)
	var cancel context.CancelFunc
	for i := 0; i < 3; i++ {
		c := t.Context()
		if i == 1 {
			c, cancel = context.WithCancel(c)
		}
		go func(id int, ctx context.Context) {
			if err := l.acquire(ctx); err == nil {
				order <- id
			}
		}(i, c)
		deadline := time.Now().Add(time.Second)
		for {
			l.mu.Lock()
			n := l.waiting.Len()
			l.mu.Unlock()
			if n == i+1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("request never queued")
			}
			time.Sleep(time.Millisecond)
		}
	}
	cancel()
	deadline := time.Now().Add(time.Second)
	for {
		l.mu.Lock()
		n := l.waiting.Len()
		l.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cancelled request still queued")
		}
		time.Sleep(time.Millisecond)
	}
	l.release()
	for _, want := range []int{0, 2} {
		select {
		case got := <-order:
			if got != want {
				t.Fatalf("acquired %d want %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatal("lost slot")
		}
		l.release()
	}
}

func TestReplicaCannotSubstituteNewerOrUncertifiedReply(t *testing.T) {
	g := &Gateway{}
	defer g.channels.close()
	req := &workerv1.TopKRequest{Scope: "fabric", Revision: "cut", OwnershipEpoch: 1}
	var calls atomic.Int64
	var replicas []pgReplica
	for _, id := range []string{"r0", "r1", "r2"} {
		id := id
		replicas = append(replicas, makeReplica(t, id, func(_ context.Context, q *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
			calls.Add(1)
			b := replicaBoard(q, id)
			if id == "r0" {
				b.Revision = "newer"
				b.OwnershipEpoch = 1
				b.Complete = true
			}
			return b, nil
		}))
	}
	shard := shardCall{shard: pgShard{ID: "s1", Replicas: replicas}, channels: &g.channels}
	_, err := shard.TopK(t.Context(), req)
	if status.Code(err) != codes.FailedPrecondition || calls.Load() != 2 || shard.accepted.ID != "" {
		t.Fatalf("err=%v calls=%d accepted=%s", err, calls.Load(), shard.accepted.ID)
	}
}

func TestReplaceOnlyWithdrawnContributorBeforeMerge(t *testing.T) {
	end := time.Now().UTC().Truncate(time.Minute)
	f := &fixtureAuthority{m: ownership.Manifest{Scope: "scope", Epoch: 1, Topic: "source", Owners: []string{"a", "b"}}, epoch: 1, rev: 4}
	f.cut = readcut.Publication{Scope: "scope", Epoch: 1, Topic: "source", Metric: "bytes", Offsets: ownership.Cut{0: 1, 1: 1}, Start: end.Add(-15 * time.Minute), End: end, Watermark: end, Expires: end.Add(time.Hour)}
	var counts [3]atomic.Int64
	for _, id := range []string{"a", "b"} {
		var replicas []pgReplica
		for j, rid := range []string{"first", "second"} {
			if id == "b" && j == 1 {
				break
			}
			replicas = append(replicas, makeReplica(t, rid, func(_ context.Context, q *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
				if id == "a" {
					counts[j].Add(1)
				} else {
					counts[2].Add(1)
				}
				if id == "a" && j == 0 {
					f.mu.Lock()
					shards := append([]pgShard(nil), f.shards...)
					shards[0].Replicas = shards[0].Replicas[1:]
					f.shards = shards
					f.mu.Unlock()
				}
				return &workerv1.TopKResponse{Scope: q.Scope, ShardId: id, ReplicaId: rid, InstanceId: rid + "-boot", AsOf: q.End, MetricId: "bytes", Revision: q.Revision, OwnershipEpoch: 1, Complete: true}, nil
			}))
		}
		f.shards = append(f.shards, pgShard{ID: id, Replicas: replicas})
	}
	g := &Gateway{strict: newStrictGateway(f), now: time.Now, timeout: time.Second}
	defer g.channels.close()
	s := httptest.NewServer(g)
	defer s.Close()
	checkHTTP(t, s, "GET", "/v2/top?scope=scope&window=5m&revision="+f.cut.ID(), 200)
	for i := range counts {
		if n := counts[i].Load(); n != 1 {
			t.Fatalf("replica %d served %d times", i, n)
		}
	}
}
