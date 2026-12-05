package query

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const testLease = 9 * time.Second

func dynamicGateway(t *testing.T, path string, elapsed *atomic.Int64) *Gateway {
	t.Helper()
	g, err := NewDynamic(path, testLease, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	g.now = func() time.Time { return pinnedEnd.Add(time.Duration(elapsed.Load())) }
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func registryClient(t *testing.T, g *Gateway) workerv1.ShardRegistryClient {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	workerv1.RegisterShardRegistryServer(server, g)
	go func() { _ = server.Serve(l) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///"+l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return workerv1.NewShardRegistryClient(conn)
}

func beat(t *testing.T, client workerv1.ShardRegistryClient, scope, shard, instance, endpoint string, ready bool, want codes.Code) {
	t.Helper()
	resp, err := client.Heartbeat(t.Context(), &workerv1.HeartbeatRequest{
		Scope: scope, ShardId: shard, InstanceId: instance, Endpoint: endpoint, Ready: ready,
	})
	if status.Code(err) != want || (err == nil && resp.LeaseMillis != testLease.Milliseconds()) {
		t.Fatalf("heartbeat %s/%s: response=%v err=%v, want %s", scope, shard, resp, err, want)
	}
}

func retire(t *testing.T, client workerv1.ShardRegistryClient, scope, shard, instance string, want codes.Code) {
	t.Helper()
	_, err := client.Retire(t.Context(), &workerv1.RetireRequest{Scope: scope, ShardId: shard, InstanceId: instance})
	if status.Code(err) != want {
		t.Fatalf("retire %s/%s: %v, want %s", scope, shard, err, want)
	}
}

func queryScope(t *testing.T, g *Gateway, scope string, want int) string {
	t.Helper()
	rec := httptest.NewRecorder()
	g.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/top?scope="+scope+"&window=5m", nil))
	if rec.Code != want {
		t.Fatalf("scope %q: %d %s, want %d", scope, rec.Code, rec.Body, want)
	}
	return rec.Body.String()
}

func TestRegisteredShardsRouteAndMerge(t *testing.T) {
	var elapsed atomic.Int64
	g := dynamicGateway(t, filepath.Join(t.TempDir(), "state"), &elapsed)
	reg := registryClient(t, g)
	var aCalls, bCalls atomic.Int32
	first := worker(t, func(_ context.Context, q *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		aCalls.Add(1)
		return board(row{Key: q.Scope + "-first", Score: 12}), nil
	})
	second := worker(t, func(_ context.Context, q *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		bCalls.Add(1)
		return board(row{Key: q.Scope + "-second", Score: 20}), nil
	})
	queryScope(t, g, "a", 404)
	beat(t, reg, "a", "shard-1", "boot-1", first, true, codes.OK)
	beat(t, reg, "a", "shard-2", "boot-2", second, false, codes.OK)
	beat(t, reg, "a", "duplicate", "boot-3", first, true, codes.AlreadyExists)
	beat(t, reg, "a", "shard-1", "boot-3", second, true, codes.AlreadyExists)
	beat(t, reg, "b", "shard-1", "boot-1", first, true, codes.OK)
	queryScope(t, g, "a", 503)
	retire(t, reg, "a", "shard-2", "", codes.FailedPrecondition)
	if got := queryScope(t, g, "b", 200); !strings.Contains(got, "b-first") || bCalls.Load() != 0 {
		t.Fatalf("cross-scope routing: %s, shard-2 calls = %d", got, bCalls.Load())
	}
	beat(t, reg, "a", "shard-2", "boot-2", second, true, codes.OK)
	got := queryScope(t, g, "a", 200)
	i, j := strings.Index(got, "a-second"), strings.Index(got, "a-first")
	if i < 0 || j <= i || aCalls.Load() != 2 || bCalls.Load() != 1 {
		t.Fatalf("incorrect merged scope: %s", got)
	}
	retire(t, reg, "a", "shard-1", "boot-1", codes.OK)
	if got := queryScope(t, g, "a", 200); strings.Contains(got, "a-first") || !strings.Contains(got, "a-second") {
		t.Fatalf("retired shard in %s", got)
	}
	retire(t, reg, "a", "shard-2", "boot-2", codes.OK)
	queryScope(t, g, "a", 404)
	queryScope(t, g, "b", 200)
}

func TestLeaseExpiryAndRestartPreserveCompleteness(t *testing.T) {
	path := filepath.Join(t.TempDir(), "members.json")
	var elapsed atomic.Int64
	g := dynamicGateway(t, path, &elapsed)
	reg := registryClient(t, g)
	workerA := worker(t, func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error) { return board(), nil })
	workerB := worker(t, func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error) { return board(), nil })
	beat(t, reg, "a", "1", "old", workerA, true, codes.OK)
	beat(t, reg, "a", "2", "sibling", workerB, true, codes.OK)
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if before.Mode().Perm() != 0600 {
		t.Fatalf("membership file permissions: %v", before.Mode())
	}
	elapsed.Add(int64(testLease / 2))
	beat(t, reg, "a", "2", "sibling", workerB, true, codes.OK)
	elapsed.Add(int64(testLease / 2)) // first shard just expired
	queryScope(t, g, "a", 503)
	beat(t, reg, "a", "1", "new", workerA, true, codes.OK)
	beat(t, reg, "a", "1", "old", workerA, true, codes.AlreadyExists)
	retire(t, reg, "a", "1", "old", codes.FailedPrecondition)
	queryScope(t, g, "a", 200)
	after, err := os.Stat(path)
	if err != nil || !os.SameFile(before, after) {
		t.Fatalf("renewals rewrote membership: %v", err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	g = dynamicGateway(t, path, &elapsed)
	reg = registryClient(t, g)
	queryScope(t, g, "a", 503)
	beat(t, reg, "a", "1", "new", workerA, true, codes.OK)
	queryScope(t, g, "a", 503)
	retire(t, reg, "a", "2", "", codes.OK)
	queryScope(t, g, "a", 200)
	elapsed.Add(int64(testLease))
	queryScope(t, g, "a", 503)
	retire(t, reg, "a", "1", "", codes.OK)
	retire(t, reg, "a", "1", "", codes.OK)
	queryScope(t, g, "a", 404)
	g.Close()
	g = dynamicGateway(t, path, &elapsed)
	queryScope(t, g, "a", 404)
}

func TestJoinDuringCollectionRejectsStaleMerge(t *testing.T) {
	var elapsed atomic.Int64
	g := dynamicGateway(t, filepath.Join(t.TempDir(), "state"), &elapsed)
	reg := registryClient(t, g)
	entered, release := make(chan struct{}), make(chan struct{})
	first := worker(t, func(ctx context.Context, q *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		close(entered)
		select {
		case <-release:
			return board(), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	beat(t, reg, "a", "one", "boot", first, true, codes.OK)
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		g.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/top?scope=a&window=5m", nil))
		close(done)
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("request did not reach first shard")
	}
	beat(t, reg, "a", "two", "next", "grpc://127.0.0.1:1", false, codes.OK)
	close(release)
	<-done
	if rec.Code != 503 || strings.Contains(rec.Body.String(), "entries") {
		t.Fatalf("incomplete response %d %s", rec.Code, rec.Body)
	}
}

func TestMembershipFileErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	for _, data := range []string{"", "{}", `{"version":2,"scopes":{}}`, `{"version":1,"scopes":{"bad":["a","a"]}}`} {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := NewDynamic(path, testLease, time.Second); err == nil {
			t.Fatalf("opened invalid membership %s", data)
		}
	}
	var elapsed atomic.Int64
	path = filepath.Join(t.TempDir(), "members")
	g := dynamicGateway(t, path, &elapsed)
	reg := registryClient(t, g)
	ep := worker(t, func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error) { return board(), nil })
	beat(t, reg, "a", "1", "boot", ep, true, codes.OK)
	// Make the destination a directory so membership commits fail at rename.
	if err := os.Rename(path, path+".backup"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	retire(t, reg, "a", "1", "boot", codes.Internal)
	beat(t, reg, "another", "1", "boot", ep, false, codes.Internal)
	queryScope(t, g, "another", 404)
	queryScope(t, g, "a", 200)
}
