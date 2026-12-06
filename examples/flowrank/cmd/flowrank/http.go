package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

func workerHandler(rank workerRanker, ready *atomic.Bool, metricID string, reg *workerRegistration) http.Handler {
	return workerHTTP(rank, ready, metricID, reg, false)
}

func workerHTTP(rank workerRanker, ready *atomic.Bool, metricID string, reg *workerRegistration, managed bool) http.Handler {
	mux := http.NewServeMux()
	// Readiness and ranking requests share the DB restore and Kafka catch-up gate.
	handle := func(pattern string, serve http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			if !ready.Load() {
				http.Error(w, "rebuilding", http.StatusServiceUnavailable)
				return
			}
			if managed && r.URL.Path != "/readyz" {
				http.Error(w, "use the certified query gateway", http.StatusConflict)
				return
			}
			serve(w, r)
		})
	}
	handle("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !reg.registeredForTraffic() {
			http.Error(w, "waiting for replica registration", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	handle("GET /top", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		width, err := time.ParseDuration(q.Get("window"))
		if err != nil {
			http.Error(w, "invalid window", http.StatusBadRequest)
			return
		}
		view := rank.View()
		tenant := q.Get("tenant")
		top, err := view.Top(tenant, width)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		board := rankapi.Board{MetricID: metricID, AsOf: view.AsOf()}
		if tenant != "" { // The legacy tenant lookup returned no rows for a missing tenant.
			board.Entries = top.Entries()
		}
		writeBoard(w, board)
	})
	handle("GET /internal/top", func(w http.ResponseWriter, r *http.Request) {
		// URL.Query silently drops malformed fields. Losing a tenant filter
		// here would change the scope of the leaderboard.
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			http.Error(w, "invalid query encoding", http.StatusBadRequest)
			return
		}
		for field := range q {
			if field != "end" && field != "window" && field != "k" && field != "tenant" {
				http.Error(w, "unknown query parameter", http.StatusBadRequest)
				return
			}
		}
		width, k, err := rankapi.ParseWindowK(q)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if len(q["end"]) != 1 {
			http.Error(w, "provide end once", http.StatusBadRequest)
			return
		}
		end, err := rankapi.ParseEnd(q.Get("end"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if values, ok := q["tenant"]; ok && (len(values) != 1 || values[0] == "") {
			http.Error(w, "provide one nonempty tenant or omit it to include all tenants", http.StatusBadRequest)
			return
		}
		top, err := pinnedTop(rank, q.Get("tenant"), width, end)
		if errors.Is(err, errMinuteUnavailable) {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		entries := make([]chronorank.RankEntry[int64], min(k, top.Len()))
		for i := range entries {
			entries[i] = top.At(i)
		}
		writeBoard(w, rankapi.Board{MetricID: metricID, AsOf: end, Entries: entries})
	})
	return mux
}

func writeBoard(w http.ResponseWriter, board rankapi.Board) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(board)
}
