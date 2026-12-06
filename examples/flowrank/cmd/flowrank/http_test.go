package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

func TestWorkerHTTP(t *testing.T) {
	end := time.Date(2026, 3, 12, 11, 24, 0, 0, time.UTC)
	r, closeRanker, err := newWorkerRanker("minute", 4*time.Hour, nil, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeRanker)
	at := end.Add(-time.Minute)
	_, err = r.WriteBatch([]chronorank.WindowEvent[int64]{
		{At: at, Group: "blue", Key: "a", Score: 5},
		{At: at, Group: "green", Key: "b", Score: 11},
		{At: at, Group: "", Key: "a", Score: 5},
		{At: at, Group: "", Key: "b", Score: 11},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Publish(end); err != nil {
		t.Fatal(err)
	}
	var ready atomic.Bool
	const metricID = "json:counters.packets"
	handler := workerHandler(r, &ready, metricID, nil)
	request := func(uri string, status int) rankapi.Board {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, uri, nil))
		if w.Code != status {
			t.Fatalf("%s: got HTTP %d %s; want %d", uri, w.Code, w.Body.String(), status)
		}
		var b rankapi.Board
		if status == http.StatusOK {
			if err := json.Unmarshal(w.Body.Bytes(), &b); err != nil {
				t.Fatal(err)
			}
			if !b.AsOf.Equal(end) {
				t.Fatalf("%s: as_of=%s; want %s", uri, b.AsOf, end)
			}
			if b.MetricID != metricID {
				t.Fatalf("%s: metric_id=%q, want %q", uri, b.MetricID, metricID)
			}
		}
		return b
	}
	internal := "/internal/top?end=" + end.Format(time.RFC3339) + "&window=5m"
	request(internal, 503)
	request("/top?tenant=blue&window=5m", 503)
	ready.Store(true)

	for _, tc := range []struct {
		path string
		want []chronorank.RankEntry[int64]
	}{
		{internal + "&k=1", []chronorank.RankEntry[int64]{{Key: "b", Score: 11}}},
		{internal, []chronorank.RankEntry[int64]{{Key: "b", Score: 11}, {Key: "a", Score: 5}}},
		{internal + "&tenant=blue", []chronorank.RankEntry[int64]{{Key: "a", Score: 5}}},
		{internal + "&tenant=missing", []chronorank.RankEntry[int64]{}},
		{"/top?tenant=blue&window=5m&k=0", []chronorank.RankEntry[int64]{{Key: "a", Score: 5}}},
		{"/top?window=5m", nil},
		{"/top?tenant=&window=5m", nil},
	} {
		got := request(tc.path, 200)
		if !reflect.DeepEqual(got.Entries, tc.want) {
			t.Errorf("%s: got %#v; want %#v", tc.path, got.Entries, tc.want)
		}
	}
	request("/internal/top?window=5m", 400)
	request("/internal/top?window=5m&end=2026-03-12T11:24:30Z", 400)
	request("/internal/top?window=6m&end="+end.Format(time.RFC3339), 400)
	request(internal+"&tenant=", 400)
	request(internal+"&tenant=%zz", 400)
	request(internal+"&tenent=blue", 400)
	request(internal+"&k=101", 400)
	request("/internal/top?window=5m&end="+end.Add(time.Minute).Format(time.RFC3339), 503)
	if err := r.Publish(end.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	request(internal, 503)
}

func TestUntilNextMinute(t *testing.T) {
	for _, tc := range []struct {
		start string
		want  time.Duration
	}{
		{"2026-03-12T23:59:58.125Z", 1875 * time.Millisecond},
		{"2026-03-12T12:45:00Z", time.Minute},
		{"2026-03-12T10:00:02+05:30", 58 * time.Second},
	} {
		now, err := time.Parse(time.RFC3339Nano, tc.start)
		if err != nil {
			t.Fatal(err)
		}
		if got := untilNextMinute(now); got != tc.want {
			t.Errorf("starting %s: wait %s; want %s", now, got, tc.want)
		}
	}
}

func TestWorkerReadinessProbe(t *testing.T) {
	var ready atomic.Bool
	handler := workerHandler(nil, &ready, "", nil) // readiness never reads a board
	for _, want := range []int{http.StatusServiceUnavailable, http.StatusOK, http.StatusServiceUnavailable} {
		ready.Store(want == http.StatusOK)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != want {
			t.Errorf("GET /readyz: got %d, want %d", rec.Code, want)
		}
	}
}
