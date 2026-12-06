package query

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var pinnedEnd = time.Date(2026, 4, 1, 12, 7, 0, 0, time.UTC)

type row = chronorank.RankEntry[int64]

type topResponse struct {
	Scope    string    `json:"scope"`
	Window   string    `json:"window"`
	Tenant   string    `json:"tenant"`
	AsOf     time.Time `json:"as_of"`
	MetricID string    `json:"metric_id"`
	Entries  []row     `json:"entries"`
}

type topKFunc func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error)

type testWorker struct {
	workerv1.UnimplementedRankingWorkerServer
	top topKFunc
}

func (w *testWorker) TopK(ctx context.Context, req *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
	return w.top(ctx, req)
}

func worker(t *testing.T, top topKFunc) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	workerv1.RegisterRankingWorkerServer(s, &testWorker{top: top})
	go func() { _ = s.Serve(l) }()
	t.Cleanup(s.Stop)
	return "grpc://" + l.Addr().String()
}

func serveGateway(t *testing.T, routes map[string][]string, deadline time.Duration) *httptest.Server {
	t.Helper()
	now := func() time.Time { return pinnedEnd.Add(59*time.Second + 750*time.Millisecond) }
	gw, err := newGateway(routes, now, deadline)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gw.Close() })
	s := httptest.NewServer(gw)
	t.Cleanup(s.Close)
	return s
}

func checkHTTP(t *testing.T, s *httptest.Server, method, path string, wantStatus int) []byte {
	t.Helper()
	req, err := http.NewRequest(method, s.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := s.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != wantStatus {
		t.Fatalf("%s %s: got %d (%s), want %d", method, path, resp.StatusCode, body, wantStatus)
	}
	return body
}

func board(entries ...row) *workerv1.TopKResponse {
	b := &workerv1.TopKResponse{AsOf: timestamppb.New(pinnedEnd), MetricId: "json:bytes"}
	for _, entry := range entries {
		b.Entries = append(b.Entries, &workerv1.RankEntry{Key: proto.String(entry.Key), Score: proto.Int64(entry.Score)})
	}
	return b
}

func TestScopeFanoutPinsEndFiltersTenantAndMergesTopK(t *testing.T) {
	local := [][]row{
		{{Key: "zebra", Score: 10}, {Key: "fox", Score: 8}},
		{{Key: "lion", Score: 12}, {Key: "bear", Score: 10}},
		{{Key: "ape", Score: 10}, {Key: "bee", Score: 9}},
	}
	routes := map[string][]string{}
	var calls [3]atomic.Int32
	for i, rows := range local {
		u := worker(t, func(ctx context.Context, req *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
			calls[i].Add(1)
			if !req.End.AsTime().Equal(pinnedEnd) || req.WindowMinutes != 15 || req.K != 3 {
				t.Errorf("shard %d got %v", i, req)
			}
			switch req.GetTenant() {
			case "":
				if req.Tenant != nil {
					t.Error("scope-wide query sent an empty tenant")
				}
				return board(rows...), nil
			case "blue + red":
				if i == 1 {
					return board(row{Key: "tenant-only", Score: 19}), nil
				}
			}
			return board(), nil
		})
		routes["fabric-a"] = append(routes["fabric-a"], u)
	}
	var otherCalls atomic.Int32
	routes["fabric-b"] = []string{worker(t, func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		otherCalls.Add(1)
		return board(row{Key: "wrong-scope", Score: 999}), nil
	})}
	s := serveGateway(t, routes, 3*time.Second)
	for _, tc := range []struct {
		tenant string
		want   []row
	}{
		{"", []row{{Key: "lion", Score: 12}, {Key: "ape", Score: 10}, {Key: "bear", Score: 10}}},
		{"blue + red", []row{{Key: "tenant-only", Score: 19}}},
		{"no-data", []row{}},
	} {
		path := "/v1/top?scope=fabric-a&window=15m&k=3"
		if tc.tenant != "" {
			path += "&tenant=" + url.QueryEscape(tc.tenant)
		}
		body := checkHTTP(t, s, http.MethodGet, path, http.StatusOK)
		var got topResponse
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatal(err)
		}
		if got.Scope != "fabric-a" || got.Window != "15m" || got.Tenant != tc.tenant || got.MetricID != "json:bytes" || !got.AsOf.Equal(pinnedEnd) || !reflect.DeepEqual(got.Entries, tc.want) {
			t.Errorf("query %q: got %s, want entries %v at %s", tc.tenant, body, tc.want, pinnedEnd)
		}
	}
	for i := range calls {
		if n := calls[i].Load(); n != 3 {
			t.Errorf("worker %d received %d queries, want 3", i, n)
		}
	}
	if otherCalls.Load() != 0 {
		t.Error("query crossed scope boundary")
	}
}

func TestScopeAndLegacyRegionResponse(t *testing.T) {
	const scope = "checkout/production"
	var calls atomic.Int32
	shard := worker(t, func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		calls.Add(1)
		return board(row{Key: "checkout", Score: 7}), nil
	})
	gateway := serveGateway(t, map[string][]string{scope: {shard}}, 3*time.Second)
	for _, param := range []string{"scope", "region"} {
		t.Run(param, func(t *testing.T) {
			query := url.Values{param: {scope}, "tenant": {"blue"}, "window": {"5m"}}
			body := checkHTTP(t, gateway, http.MethodGet, "/v1/top?"+query.Encode(), http.StatusOK)
			var got map[string]any
			if err := json.Unmarshal(body, &got); err != nil {
				t.Fatal(err)
			}
			want := map[string]any{
				param: scope, "window": "5m", "tenant": "blue", "metric_id": "json:bytes",
				"as_of": pinnedEnd.Format(time.RFC3339), "entries": []any{map[string]any{"Key": "checkout", "Score": float64(7)}},
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("response = %s, want %+v", body, want)
			}
		})
	}
	if got := calls.Load(); got != 2 {
		t.Errorf("worker calls = %d, want 2", got)
	}
}

func TestMergedHTTPEntriesCarryWinningMetadata(t *testing.T) {
	shard := func(key string, score int64, metadata string) string {
		return worker(t, func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
			b := board(row{Key: key, Score: score})
			b.Entries[0].MetadataJson = []byte(metadata)
			return b, nil
		})
	}
	gateway := serveGateway(t, map[string][]string{"scope-a": {
		shard("blue", 5, `{"site":"west"}`),
		shard("green", 9, `{"device":{"id":9007199254740993}}`),
		shard("red", 2, `{"site":"east"}`),
	}}, 3*time.Second)
	body := checkHTTP(t, gateway, http.MethodGet, "/v1/top?scope=scope-a&window=5m&k=2", http.StatusOK)
	var got struct {
		Entries []struct {
			Key      string
			Metadata json.RawMessage
		}
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Entries) != 2 || got.Entries[0].Key != "green" || string(got.Entries[0].Metadata) != `{"device":{"id":9007199254740993}}` ||
		got.Entries[1].Key != "blue" || string(got.Entries[1].Metadata) != `{"site":"west"}` {
		t.Fatalf("unexpected merged response %s", body)
	}
}

func TestWorkerMetricAgreement(t *testing.T) {
	metricWorker := func(t *testing.T, id string) string {
		return worker(t, func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
			b := board()
			b.MetricId = id
			return b, nil
		})
	}
	for _, tc := range []struct {
		first, second string
		status        int
	}{
		{"json:packets", "json:packets", 200}, {"json:bytes", "json:packets", 502},
		{"", "", 502}, {"json:bytes", "", 502},
	} {
		t.Run(tc.first+"_"+tc.second, func(t *testing.T) {
			workers := []string{metricWorker(t, tc.first), metricWorker(t, tc.second)}
			s := serveGateway(t, map[string][]string{"fabric-a": workers}, 3*time.Second)
			body := checkHTTP(t, s, http.MethodGet, "/v1/top?scope=fabric-a&window=5m", tc.status)
			if tc.status == 200 {
				var got topResponse
				if err := json.Unmarshal(body, &got); err != nil || got.MetricID != tc.first {
					t.Errorf("metric_id in %s, want %s", body, tc.first)
				}
			}
		})
	}
}

func TestIncompleteOrInvalidFanoutFails(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply *workerv1.TopKResponse
		err   error
		want  int
	}{
		{"old generation", &workerv1.TopKResponse{AsOf: timestamppb.New(pinnedEnd.Add(-time.Minute)), MetricId: "json:bytes"}, nil, 502},
		{"missing end", &workerv1.TopKResponse{MetricId: "json:bytes"}, nil, 502},
		{"rebuilding", nil, status.Error(codes.Unavailable, "rebuilding"), 503},
		{"unsupported window", nil, status.Error(codes.InvalidArgument, "unsupported window"), 422},
		{"downstream failure", nil, status.Error(codes.Internal, "unexpected failure"), 502},
		{"worker timeout", nil, status.Error(codes.DeadlineExceeded, "worker deadline"), 504},
		{"missing score", &workerv1.TopKResponse{AsOf: timestamppb.New(pinnedEnd), MetricId: "json:bytes", Entries: []*workerv1.RankEntry{{Key: proto.String("b")}}}, nil, 502},
		{"non-object metadata", &workerv1.TopKResponse{AsOf: timestamppb.New(pinnedEnd), MetricId: "json:bytes", Entries: []*workerv1.RankEntry{{Key: proto.String("b"), Score: proto.Int64(8), MetadataJson: []byte(`["tag"]`)}}}, nil, 502},
		{"duplicate flow across workers", board(row{Key: "a", Score: 5}), nil, 502},
		{"unsorted worker", board(row{Key: "x", Score: 2}, row{Key: "y", Score: 3}), nil, 502},
		{"too many entries", board(row{Key: "x", Score: 2}, row{Key: "y", Score: 1}, row{Key: "z", Score: 0}), nil, 502},
		{"oversize response", board(row{Key: strings.Repeat("x", maxWorkerBytes), Score: 5}), nil, 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok := worker(t, func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
				return board(row{Key: "a", Score: 4}), nil
			})
			bad := worker(t, func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error) { return tc.reply, tc.err })
			s := serveGateway(t, map[string][]string{"fabric-a": {ok, bad}}, 3*time.Second)
			body := checkHTTP(t, s, http.MethodGet, "/v1/top?scope=fabric-a&window=5m&k=2", tc.want)
			var problem map[string]any
			if err := json.Unmarshal(body, &problem); err != nil || problem["error"] == nil || problem["entries"] != nil {
				t.Errorf("unexpected partial result %s", body)
			}
		})
	}
}

func TestWorkersFanOutConcurrently(t *testing.T) {
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	var urls []string
	for range 3 {
		urls = append(urls, worker(t, func(ctx context.Context, req *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
			if req.K != 10 {
				t.Errorf("default k = %d, want 10", req.K)
			}
			started <- struct{}{}
			select {
			case <-release:
				return board(), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}))
	}
	s := serveGateway(t, map[string][]string{"fabric-a": urls}, 5*time.Second)
	done := make(chan int, 1)
	go func() {
		resp, err := s.Client().Get(s.URL + "/v1/top?scope=fabric-a&window=5m")
		if err != nil {
			done <- 0
			return
		}
		resp.Body.Close()
		done <- resp.StatusCode
	}()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for range urls {
		select {
		case <-started:
		case <-timer.C:
			close(release)
			t.Fatal("a worker waited for another worker to finish before starting")
		}
	}
	close(release)
	if status := <-done; status != http.StatusOK {
		t.Fatalf("fanout status %d", status)
	}
}

func TestBadRequestsNeverReachWorkers(t *testing.T) {
	var calls atomic.Int32
	u := worker(t, func(context.Context, *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		calls.Add(1)
		return board(), nil
	})
	s := serveGateway(t, map[string][]string{"fabric-a": {u}}, 3*time.Second)
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/v1/top?window=15m", 400},
		{"/v1/top?scope=&window=15m", 400},
		{"/v1/top?scope=+&window=15m", 400},
		{"/v1/top?scope=fabric-a&scope=fabric-a&window=15m", 400},
		{"/v1/top?region=fabric-a&region=fabric-a&window=15m", 400},
		{"/v1/top?scope=fabric-a&region=fabric-a&window=15m", 400},
		{"/v1/top?scope=fabric-a&region=fabric-b&window=15m", 400},
		{"/v1/top?region=fabric-b&window=15m", 404},
		{"/v1/top?scope=fabric-b&window=15m", 404},
		{"/v1/top?scope=fabric-a&window=0s", 400},
		{"/v1/top?scope=fabric-a&window=90s", 400},
		{"/v1/top?scope=fabric-a&window=5m&k=101", 400},
		{"/v1/top?scope=fabric-a&window=5m&k=0", 400},
		{"/v1/top?scope=fabric-a&window=5m&k=2&k=3", 400},
		{"/v1/top?scope=fabric-a&window=5m&end=2026-04-01T12:00:00Z", 400},
		{"/not-a-route", 404},
	} {
		checkHTTP(t, s, http.MethodGet, tc.path, tc.want)
	}
	checkHTTP(t, s, http.MethodPost, "/v1/top?scope=fabric-a&window=15m", 405)
	if calls.Load() != 0 {
		t.Fatal("invalid public request reached a worker")
	}
}

func TestDeadlineCancelsBlockedWorker(t *testing.T) {
	cancelled := make(chan struct{})
	u := worker(t, func(ctx context.Context, _ *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		select {
		case <-ctx.Done():
			close(cancelled)
			return nil, ctx.Err()
		case <-time.After(3 * time.Second):
			return nil, status.Error(codes.Internal, "worker missed request cancellation")
		}
	})
	s := serveGateway(t, map[string][]string{"fabric-a": {u}}, 150*time.Millisecond)
	checkHTTP(t, s, http.MethodGet, "/v1/top?scope=fabric-a&window=15m", 504)
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("deadline did not cancel worker RPC")
	}
}

func TestClientCancellationReachesWorker(t *testing.T) {
	started, cancelled := make(chan struct{}), make(chan struct{})
	u := worker(t, func(ctx context.Context, _ *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		close(started)
		select {
		case <-ctx.Done():
			close(cancelled)
			return nil, ctx.Err()
		case <-time.After(3 * time.Second):
			return nil, status.Error(codes.Internal, "worker missed request cancellation")
		}
	})
	s := serveGateway(t, map[string][]string{"fabric-a": {u}}, 10*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.URL+"/v1/top?scope=fabric-a&window=15m", nil)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		resp, err := s.Client().Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("request failed to reach worker")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("client cancellation: %v", err)
	}
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("client cancellation did not cancel worker RPC")
	}
}

func TestInvalidRoutes(t *testing.T) {
	for _, routes := range []map[string][]string{
		{}, {"fabric-a": {}}, {"fabric-a": {"://bad-url"}},
		{"fabric-a": {"grpc://One.:9000", "grpc://one:09000/"}},
		{"fabric-a": {"grpc://one:9001"}, "fabric-b": {"grpcs://one:9001"}},
		{"fabric-a": {"http://127.0.0.1:8080"}}, {"fabric-a": {"grpcs://one"}}, {"fabric-a": {"grpc://one:90/path"}},
		{"fabric-a": {"grpc://one:0"}}, {"fabric-a": {"grpc://u@one:1"}}, {"fabric-a": {"grpc://one:1?k=1"}},
	} {
		if _, err := newGateway(routes, time.Now, time.Second); err == nil {
			t.Errorf("accepted invalid routes %v", routes)
		}
	}
}

func TestLoadRoutes(t *testing.T) {
	file := filepath.Join(t.TempDir(), "routes.json")
	for _, tc := range []struct {
		data string
		ok   bool
	}{
		{`{"fabric-a":["grpc://worker1:9091","grpcs://worker2:443"],"fabric-b":["grpc://worker3:9000"]}`, true},
		{`{"fabric-a":["grpc://worker1:9091"],"fabric-a":["http://worker2"]}`, false},
		{`{"fabric-a":null}`, false},
		{`{"fabric-a":["grpc://worker1:9091"]} {}`, false},
	} {
		if err := os.WriteFile(file, []byte(tc.data), 0600); err != nil {
			t.Fatal(err)
		}
		gw, err := New(file, time.Second)
		if err == nil {
			t.Cleanup(func() { _ = gw.Close() })
		}
		if (err == nil) != tc.ok {
			t.Fatalf("loadRoutes(%s) error=%v", tc.data, err)
		}
		if tc.ok && (len(gw.routes["fabric-a"]) != 2 || len(gw.routes["fabric-b"]) != 1) {
			t.Fatalf("unexpected routes %v", gw.routes)
		}
	}
}
