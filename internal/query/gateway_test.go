package query

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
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

func worker(t *testing.T, serve http.HandlerFunc) string {
	t.Helper()
	s := httptest.NewServer(serve)
	t.Cleanup(s.Close)
	return s.URL
}

func serveGateway(t *testing.T, routes map[string][]string, deadline time.Duration) *httptest.Server {
	t.Helper()
	now := func() time.Time { return pinnedEnd.Add(59*time.Second + 750*time.Millisecond) }
	gw, err := newGateway(routes, http.DefaultClient, now, deadline)
	if err != nil {
		t.Fatal(err)
	}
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

func board(w http.ResponseWriter, end time.Time, entries []row) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"as_of": end, "entries": entries})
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
		u := worker(t, func(w http.ResponseWriter, req *http.Request) {
			calls[i].Add(1)
			q := req.URL.Query()
			end, err := time.Parse(time.RFC3339Nano, q.Get("end"))
			if err != nil || !end.Equal(pinnedEnd) {
				t.Errorf("worker %d end = %q, want %s", i, q.Get("end"), pinnedEnd)
			}
			width, err := time.ParseDuration(q.Get("window"))
			if req.Method != http.MethodGet || req.URL.Path != "/internal/top" || err != nil || width != 15*time.Minute || q.Get("k") != "3" {
				t.Errorf("worker %d received %s %s", i, req.Method, req.URL)
			}
			switch q.Get("tenant") {
			case "":
				if q.Has("tenant") {
					t.Error("scope-wide query sent an empty tenant parameter")
				}
				board(w, end, rows)
			case "blue + red":
				if i == 1 {
					board(w, end, []row{{Key: "tenant-only", Score: 19}})
				} else {
					board(w, end, []row{})
				}
			default:
				board(w, end, []row{})
			}
		})
		routes["fabric-a"] = append(routes["fabric-a"], u)
	}
	var otherCalls atomic.Int32
	routes["fabric-b"] = []string{worker(t, func(w http.ResponseWriter, _ *http.Request) {
		otherCalls.Add(1)
		board(w, pinnedEnd, []row{{Key: "wrong-scope", Score: 999}})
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
	shard := worker(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if q := r.URL.Query(); q.Has("scope") || q.Has("region") {
			t.Errorf("worker received gateway routing parameter: %s", r.URL.RawQuery)
		}
		board(w, pinnedEnd, []row{{Key: "checkout", Score: 7}})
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

func TestWorkerMetricAgreement(t *testing.T) {
	// Every shard must identify the same score even for groups with no keys.
	metricWorker := func(t *testing.T, metricJSON string) string {
		t.Helper()
		return worker(t, func(w http.ResponseWriter, _ *http.Request) {
			response := map[string]any{"as_of": pinnedEnd, "entries": []row{}}
			if metricJSON != "" {
				response["metric_id"] = json.RawMessage(metricJSON)
			}
			_ = json.NewEncoder(w).Encode(response)
		})
	}
	for _, tc := range []struct {
		name, first, second, wantMetric string
		status                          int
	}{
		{"legacy plus bytes", "", `"json:bytes"`, "json:bytes", 200},
		{"protobuf", `"protobuf:sample.Flow:packets"`, `"protobuf:sample.Flow:packets"`, "protobuf:sample.Flow:packets", 200},
		{"legacy plus packets", "", `"json:packets"`, "", 502},
		{"different fields", `"json:packets"`, `"json:bytes"`, "", 502},
		{"explicit null", "", "null", "", 502},
		{"explicit empty", "", `""`, "", 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workers := []string{metricWorker(t, tc.first), metricWorker(t, tc.second)}
			s := serveGateway(t, map[string][]string{"fabric-a": workers}, 3*time.Second)
			body := checkHTTP(t, s, http.MethodGet, "/v1/top?scope=fabric-a&window=5m", tc.status)
			if tc.status == http.StatusOK {
				var got topResponse
				if err := json.Unmarshal(body, &got); err != nil || got.MetricID != tc.wantMetric {
					t.Errorf("response = %s, want metric_id %q", body, tc.wantMetric)
				}
			}
		})
	}
}

func TestIncompleteOrInvalidFanoutFails(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail http.HandlerFunc
		want int
	}{
		{"old generation", func(w http.ResponseWriter, _ *http.Request) { board(w, pinnedEnd.Add(-time.Minute), []row{}) }, 502},
		{"rebuilding", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "rebuilding", 503) }, 503},
		{"unsupported window", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "unsupported", 422) }, 422},
		{"downstream failure", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "failure", 500) }, 502},
		{"malformed body", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "{") }, 502},
		{"missing entries", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{"as_of": pinnedEnd})
		}, 502},
		{"null entries", func(w http.ResponseWriter, _ *http.Request) { board(w, pinnedEnd, nil) }, 502},
		{"duplicate flow across workers", func(w http.ResponseWriter, _ *http.Request) { board(w, pinnedEnd, []row{{Key: "a", Score: 5}}) }, 502},
		{"unsorted worker", func(w http.ResponseWriter, _ *http.Request) {
			board(w, pinnedEnd, []row{{Key: "x", Score: 2}, {Key: "y", Score: 3}})
		}, 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok := worker(t, func(w http.ResponseWriter, _ *http.Request) { board(w, pinnedEnd, []row{{Key: "a", Score: 4}}) })
			bad := worker(t, tc.fail)
			s := serveGateway(t, map[string][]string{"fabric-a": {ok, bad}}, 3*time.Second)
			checkHTTP(t, s, http.MethodGet, "/v1/top?scope=fabric-a&window=5m", tc.want)
		})
	}
}

func TestWorkersFanOutConcurrently(t *testing.T) {
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	var urls []string
	for range 3 {
		urls = append(urls, worker(t, func(w http.ResponseWriter, req *http.Request) {
			if k := req.URL.Query().Get("k"); k != "10" {
				t.Errorf("default k = %q, want 10", k)
			}
			started <- struct{}{}
			select {
			case <-release:
				board(w, pinnedEnd, []row{})
			case <-req.Context().Done():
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
	u := worker(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		board(w, pinnedEnd, []row{})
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
	u := worker(t, func(w http.ResponseWriter, req *http.Request) {
		select {
		case <-req.Context().Done():
			close(cancelled)
		case <-time.After(3 * time.Second):
			http.Error(w, "worker missed request cancellation", 500)
		}
	})
	s := serveGateway(t, map[string][]string{"fabric-a": {u}}, 150*time.Millisecond)
	checkHTTP(t, s, http.MethodGet, "/v1/top?scope=fabric-a&window=15m", 504)
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("deadline did not cancel worker HTTP request")
	}
}

func TestClientCancellationReachesWorker(t *testing.T) {
	started, cancelled := make(chan struct{}), make(chan struct{})
	u := worker(t, func(w http.ResponseWriter, req *http.Request) {
		close(started)
		select {
		case <-req.Context().Done():
			close(cancelled)
		case <-time.After(3 * time.Second):
			http.Error(w, "worker missed request cancellation", 500)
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
		t.Fatal("client cancellation did not cancel worker HTTP request")
	}
}

func TestInvalidRoutes(t *testing.T) {
	for _, routes := range []map[string][]string{
		{}, {"fabric-a": {}}, {"fabric-a": {"://bad-url"}},
		{"fabric-a": {"http://one", "http://one/"}},
		{"fabric-a": {"http://one"}, "fabric-b": {"http://one"}},
	} {
		if _, err := newGateway(routes, http.DefaultClient, time.Now, time.Second); err == nil {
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
		{`{"fabric-a":["http://worker1","https://worker2"],"fabric-b":["http://worker3"]}`, true},
		{`{"fabric-a":["http://worker1"],"fabric-a":["http://worker2"]}`, false},
		{`{"fabric-a":null}`, false},
		{`{"fabric-a":["http://worker1"]} {}`, false},
	} {
		if err := os.WriteFile(file, []byte(tc.data), 0600); err != nil {
			t.Fatal(err)
		}
		routes, err := loadRoutes(file)
		if (err == nil) != tc.ok {
			t.Fatalf("loadRoutes(%s) error=%v", tc.data, err)
		}
		if tc.ok && (len(routes["fabric-a"]) != 2 || len(routes["fabric-b"]) != 1) {
			t.Fatalf("unexpected routes %v", routes)
		}
	}
}
