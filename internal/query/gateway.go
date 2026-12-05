// Package query serves rankings for named scopes by merging worker boards at a shared minute.
package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

const (
	maxFanout        = 8
	maxWorkerBytes   = 1 << 20
	maxCombinedBytes = 32 << 20
)

type gateway struct {
	routes  map[string][]string
	client  *http.Client
	now     func() time.Time
	timeout time.Duration
	slots   chan struct{} // shared across simultaneous queries and scopes
}

// New loads the scope-to-worker routes and constructs the public HTTP handler.
func New(routesFile string, timeout time.Duration) (http.Handler, error) {
	routes, err := loadRoutes(routesFile)
	if err != nil {
		return nil, err
	}
	return newGateway(routes, http.DefaultClient, time.Now, timeout)
}

func newGateway(routes map[string][]string, client *http.Client, now func() time.Time, timeout time.Duration) (*gateway, error) {
	if client == nil || now == nil || timeout <= 0 {
		return nil, fmt.Errorf("gateway requires an HTTP client, clock and positive timeout")
	}
	normalized, err := normalizeRoutes(routes)
	if err != nil {
		return nil, err
	}
	// A worker's redirect could move a query outside its assigned scope.
	c := *client
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &gateway{normalized, &c, now, timeout, make(chan struct{}, maxFanout)}, nil
}

type topQuery struct {
	window, tenant string
	end            time.Time
	k              int
}

type result struct {
	Scope        string `json:"scope,omitempty"`
	LegacyRegion string `json:"region,omitempty"`
	Window       string `json:"window"`
	Tenant       string `json:"tenant,omitempty"`
	rankapi.Board
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	end := g.now().UTC().Truncate(time.Minute)
	if r.URL.Path != "/v1/top" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		replyError(w, http.StatusMethodNotAllowed, "use GET")
		return
	}
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		replyError(w, http.StatusBadRequest, "invalid query encoding")
		return
	}
	for field, values := range params {
		if field != "scope" && field != "region" && field != "tenant" && field != "window" && field != "k" {
			replyError(w, http.StatusBadRequest, "unknown query parameter")
			return
		}
		if len(values) != 1 || values[0] == "" {
			replyError(w, http.StatusBadRequest, "parameters must have one nonempty value")
			return
		}
	}
	// Existing v1 clients use "region" in both the request and response.
	scope, legacyRegion := params.Get("scope"), params.Get("region")
	if scope != "" && legacyRegion != "" {
		replyError(w, http.StatusBadRequest, "provide only one of scope and region")
		return
	}
	route := scope
	if route == "" {
		route = legacyRegion
	}
	if strings.TrimSpace(route) == "" {
		replyError(w, http.StatusBadRequest, "scope is required")
		return
	}
	_, k, err := rankapi.ParseWindowK(params)
	if err != nil {
		replyError(w, http.StatusBadRequest, err.Error())
		return
	}
	workers, ok := g.routes[route]
	if !ok {
		replyError(w, http.StatusNotFound, "unknown scope")
		return
	}
	q := topQuery{window: params.Get("window"), tenant: params.Get("tenant"), end: end, k: k}
	ctx, cancel := context.WithTimeout(r.Context(), g.timeout)
	defer cancel()
	board, err := g.gather(ctx, workers, q)
	if err != nil {
		status := http.StatusServiceUnavailable
		var failure *workerError
		var networkError net.Error
		if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &networkError) && networkError.Timeout() {
			status = http.StatusGatewayTimeout
		} else if errors.As(err, &failure) {
			status = failure.status
		}
		replyError(w, status, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result{Scope: scope, LegacyRegion: legacyRegion, Window: q.window, Tenant: q.tenant, Board: *board})
}

func replyError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}

type workerError struct {
	status int
	text   string
}

func (e *workerError) Error() string { return e.text }

// An error from any worker cancels outstanding requests. The gateway does
// not emit a response body until every contribution has been validated.
func (g *gateway) gather(ctx context.Context, workers []string, q topQuery) (*rankapi.Board, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	params := url.Values{"window": {q.window}, "end": {q.end.Format(time.RFC3339)}, "k": {strconv.Itoa(q.k)}}
	if q.tenant != "" {
		params.Set("tenant", q.tenant)
	}
	suffix := "/internal/top?" + params.Encode()
	boards := make([]*rankapi.Board, len(workers))
	var totalBytes atomic.Int64
	var next atomic.Int64
	var wg sync.WaitGroup
	var once sync.Once
	var firstErr error
	for i := 0; i < min(len(workers), maxFanout); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				index := int(next.Add(1) - 1)
				if index >= len(workers) {
					return
				}
				select {
				case g.slots <- struct{}{}:
				case <-ctx.Done():
					return
				}
				board, err := g.fetch(ctx, workers[index]+suffix, q, &totalBytes)
				<-g.slots
				if err != nil {
					once.Do(func() { firstErr = err; cancel() })
					return
				}
				boards[index] = board
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// MergeTopK requires exclusive ownership of every key. Check all visible
	// entries, including those that would be dropped by the final limit.
	seen := make(map[string]struct{})
	shards := make([][]chronorank.RankEntry[int64], len(boards))
	metricID := boards[0].MetricID // Routes require at least one worker per scope.
	for i, board := range boards {
		if board.MetricID != metricID {
			return nil, &workerError{http.StatusBadGateway, "workers rank different metrics"}
		}
		shards[i] = board.Entries
		for _, entry := range board.Entries {
			if _, duplicate := seen[entry.Key]; duplicate {
				return nil, &workerError{http.StatusBadGateway, "duplicate key in worker results"}
			}
			seen[entry.Key] = struct{}{}
		}
	}
	best := chronorank.MergeTopK(shards, q.k)
	if best == nil {
		best = []chronorank.RankEntry[int64]{}
	}
	return &rankapi.Board{MetricID: metricID, AsOf: q.end, Entries: best}, ctx.Err()
}

func (g *gateway) fetch(ctx context.Context, endpoint string, q topQuery, totalBytes *atomic.Int64) (*rankapi.Board, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := g.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var timedOut net.Error
		if errors.As(err, &timedOut) && timedOut.Timeout() {
			return nil, context.DeadlineExceeded
		}
		return nil, &workerError{http.StatusServiceUnavailable, "worker unavailable"}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		switch resp.StatusCode {
		case http.StatusBadRequest, http.StatusUnprocessableEntity:
			return nil, &workerError{http.StatusUnprocessableEntity, "worker does not support the requested window or k"}
		case http.StatusGatewayTimeout, http.StatusRequestTimeout:
			return nil, context.DeadlineExceeded
		case http.StatusServiceUnavailable, http.StatusTooManyRequests:
			return nil, &workerError{http.StatusServiceUnavailable, "worker unavailable or not ready"}
		default:
			return nil, &workerError{http.StatusBadGateway, "unexpected worker response"}
		}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxWorkerBytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &workerError{http.StatusBadGateway, "incomplete worker response"}
	}
	if len(body) > maxWorkerBytes || totalBytes.Add(int64(len(body))) > maxCombinedBytes {
		return nil, &workerError{http.StatusBadGateway, "worker results exceed response size limit"}
	}
	// Pointer fields distinguish missing/null fields from legitimate empty
	// keys, zero scores and the timestamp of the Go zero time.
	var board struct {
		MetricID *string    `json:"metric_id"`
		AsOf     *time.Time `json:"as_of"`
		Entries  []struct {
			Key   *string `json:"Key"`
			Score *int64  `json:"Score"`
		} `json:"entries"`
	}
	// Only absence is the legacy bytes projection. An explicit null or
	// empty identity is invalid, even if every entry list happens to be empty.
	legacyID := rankapi.LegacyMetricID
	board.MetricID = &legacyID
	if err := json.Unmarshal(body, &board); err != nil || board.AsOf == nil || board.Entries == nil || len(board.Entries) > q.k {
		return nil, &workerError{http.StatusBadGateway, "invalid worker leaderboard"}
	}
	if board.MetricID == nil || strings.TrimSpace(*board.MetricID) == "" {
		return nil, &workerError{http.StatusBadGateway, "invalid worker metric_id"}
	}
	if !board.AsOf.Equal(q.end) {
		return nil, &workerError{http.StatusBadGateway, "worker returned a different publication time"}
	}
	entries := make([]chronorank.RankEntry[int64], len(board.Entries))
	for i, e := range board.Entries {
		if e.Key == nil || e.Score == nil {
			return nil, &workerError{http.StatusBadGateway, "worker entry requires a key and score"}
		}
		entries[i] = chronorank.RankEntry[int64]{Key: *e.Key, Score: *e.Score}
		if i > 0 {
			prev := entries[i-1]
			if prev.Score < *e.Score || prev.Score == *e.Score && prev.Key >= *e.Key {
				return nil, &workerError{http.StatusBadGateway, "worker ranking out of order"}
			}
		}
	}
	return &rankapi.Board{MetricID: *board.MetricID, AsOf: *board.AsOf, Entries: entries}, nil
}
