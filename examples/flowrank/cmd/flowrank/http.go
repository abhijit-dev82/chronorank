package main

import (
	"encoding/json"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

func workerHandler(rank workerRanker, ready *atomic.Bool, metricID string) http.Handler {
	mux := http.NewServeMux()
	// Both endpoints stay unavailable until DB restore and Kafka catch-up finish.
	handle := func(pattern string, serve http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			if !ready.Load() {
				http.Error(w, "rebuilding", http.StatusServiceUnavailable)
				return
			}
			serve(w, r)
		})
	}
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
		// Pin one immutable generation for both the boundary and the ranking.
		view := rank.View()
		top, err := view.Top(q.Get("tenant"), width)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if !view.AsOf().Equal(end) {
			http.Error(w, "requested minute unavailable", http.StatusServiceUnavailable)
			return
		}
		entries := make([]chronorank.RankEntry[int64], min(k, top.Len()))
		for i := range entries {
			entries[i] = top.At(i)
		}
		writeBoard(w, rankapi.Board{MetricID: metricID, AsOf: view.AsOf(), Entries: entries})
	})
	return mux
}

func writeBoard(w http.ResponseWriter, board rankapi.Board) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(board)
}
