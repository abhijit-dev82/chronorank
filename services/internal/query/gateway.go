// Package query serves rankings for named scopes by merging worker boards at a shared minute.
package query

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	maxFanout        = 8
	maxWorkerBytes   = 1 << 20
	maxCombinedBytes = 32 << 20
)

// Gateway serves the HTTP client API and owns the outbound worker channels.
type Gateway struct {
	workerv1.UnimplementedShardRegistryServer
	registry *registry // local-file registry
	shared   *pgStore  // shared registry, for multiple gateways and warm replicas
	strict   *strictGateway
	channels replicaChannels
	routes   map[string][]workerv1.RankingWorkerClient
	conns    []*grpc.ClientConn
	now      func() time.Time
	timeout  time.Duration
	slots    chan struct{} // shared across simultaneous queries and scopes
}

// New loads the scope routes and creates idle channels. A shard receives its first
// connection when a client queries its scope. The owner must call Close on shutdown.
func New(routesFile string, timeout time.Duration) (*Gateway, error) {
	routes, err := loadRoutes(routesFile)
	if err != nil {
		return nil, err
	}
	return newGateway(routes, time.Now, timeout)
}

func newGateway(routes map[string][]string, now func() time.Time, timeout time.Duration) (*Gateway, error) {
	if now == nil || timeout <= 0 {
		return nil, fmt.Errorf("gateway requires a clock and positive timeout")
	}
	normalized, err := normalizeRoutes(routes)
	if err != nil {
		return nil, err
	}
	g := &Gateway{routes: make(map[string][]workerv1.RankingWorkerClient, len(routes)), now: now,
		timeout: timeout, slots: make(chan struct{}, maxFanout)}
	for scope, endpoints := range normalized {
		for _, endpoint := range endpoints {
			conn, err := dialWorker(endpoint)
			if err != nil {
				g.Close()
				return nil, fmt.Errorf("configure worker %q: %w", endpoint.Address, err)
			}
			g.conns = append(g.conns, conn)
			g.routes[scope] = append(g.routes[scope], workerv1.NewRankingWorkerClient(conn))
		}
	}
	return g, nil
}

func dialWorker(endpoint workerEndpoint) (*grpc.ClientConn, error) {
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if endpoint.TLS {
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	return grpc.NewClient(endpoint.Target(), grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxWorkerBytes)))
}

// Close releases the gateway's worker connections.
func (g *Gateway) Close() error {
	if g.shared != nil {
		g.channels.close()
		return g.shared.close()
	}
	if g.registry != nil {
		return g.registry.close()
	}
	var err error
	for _, conn := range g.conns {
		err = errors.Join(err, conn.Close())
	}
	return err
}

type result struct {
	Scope        string `json:"scope,omitempty"`
	LegacyRegion string `json:"region,omitempty"`
	Window       string `json:"window"`
	Tenant       string `json:"tenant,omitempty"`
	rankapi.Board
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v2/handles" || r.URL.Path == "/v2/handles/top" || r.URL.Path == "/v2/handles/point" {
		g.serveHandle(w, r)
		return
	}
	if r.URL.Path == "/v2/top" || r.URL.Path == "/v2/point" {
		g.serveStrict(w, r)
		return
	}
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
	width, k, err := rankapi.ParseWindowK(params)
	if err != nil {
		replyError(w, http.StatusBadRequest, err.Error())
		return
	}
	request := &workerv1.TopKRequest{Scope: route, End: timestamppb.New(end), WindowMinutes: int64(width / time.Minute), K: uint32(k)}
	if tenant := params.Get("tenant"); tenant != "" {
		if !utf8.ValidString(tenant) {
			replyError(w, http.StatusBadRequest, "tenant must be valid UTF-8")
			return
		}
		request.Tenant = &tenant
	}
	ctx, cancel := context.WithTimeout(r.Context(), g.timeout)
	defer cancel()
	board, err := g.top(ctx, request)
	if err != nil {
		status := http.StatusServiceUnavailable
		var failure *workerError
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		} else if errors.As(err, &failure) {
			status = failure.status
		}
		replyError(w, status, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result{Scope: scope, LegacyRegion: legacyRegion, Window: params.Get("window"), Tenant: params.Get("tenant"), Board: *board})
}

func (g *Gateway) top(ctx context.Context, request *workerv1.TopKRequest) (*rankapi.Board, error) {
	if g.shared != nil {
		return g.sharedTop(ctx, request)
	}
	workers, version, routeErr := g.resolve(request.Scope)
	if routeErr != nil {
		return nil, routeErr
	}
	board, err := g.gather(ctx, workers, request)
	if g.registry != nil && !g.registry.current(request.Scope, version, g.now) {
		return nil, &workerError{http.StatusServiceUnavailable, "shard membership changed or expired during query"}
	}
	return board, err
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
func (g *Gateway) gather(ctx context.Context, workers []workerv1.RankingWorkerClient, request *workerv1.TopKRequest) (*rankapi.Board, error) {
	var totalBytes atomic.Int64
	boards, err := g.scatter(ctx, workers, request, &totalBytes)
	if err != nil {
		return nil, err
	}
	return mergeBoards(ctx, boards, request)
}

func (g *Gateway) scatter(ctx context.Context, workers []workerv1.RankingWorkerClient, request *workerv1.TopKRequest, totalBytes *atomic.Int64) ([]*rankapi.Board, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	boards := make([]*rankapi.Board, len(workers))
	var next atomic.Int64
	var wg sync.WaitGroup
	var once sync.Once
	var firstErr error
	parallel := maxFanout
	if request.Revision != "" {
		parallel = 2
	} // A wide strict query queues at most two RPCs ahead of another caller.
	for i := 0; i < min(len(workers), parallel); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				index := int(next.Add(1) - 1)
				if index >= len(workers) {
					return
				}
				queued := time.Now()
				if g.strict != nil {
					if err := g.strict.limiter.acquire(ctx); err != nil {
						return
					}
					g.strict.queueNanos.Add(time.Since(queued).Nanoseconds())
				} else {
					select {
					case g.slots <- struct{}{}:
					case <-ctx.Done():
						return
					}
				}
				board, err := fetch(ctx, workers[index], request, totalBytes)
				if g.strict != nil {
					g.strict.limiter.release()
				} else {
					<-g.slots
				}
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
	return boards, nil
}

func mergeBoards(ctx context.Context, boards []*rankapi.Board, request *workerv1.TopKRequest) (*rankapi.Board, error) {
	// MergeTopK requires exclusive ownership of every key. Check all visible
	// entries, including those that would be dropped by the final limit.
	seen := make(map[string]struct{})
	shards := make([][]chronorank.RankEntry[int64], len(boards))
	metricID := boards[0].MetricID // One validated board per logical shard.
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
	best := chronorank.MergeTopK(shards, int(request.K))
	if best == nil {
		best = []chronorank.RankEntry[int64]{}
	}
	return &rankapi.Board{MetricID: metricID, AsOf: request.End.AsTime(), Entries: best}, ctx.Err()
}

func fetch(ctx context.Context, client workerv1.RankingWorkerClient, req *workerv1.TopKRequest, totalBytes *atomic.Int64) (*rankapi.Board, error) {
	board, err := client.TopK(ctx, req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		switch status.Code(err) {
		case codes.Unimplemented:
			if req.Start != nil {
				return nil, &workerError{http.StatusConflict, "worker cannot certify the exact millisecond interval"}
			}
			return nil, &workerError{http.StatusBadGateway, "worker does not implement this RPC"}
		case codes.FailedPrecondition:
			return nil, &workerError{http.StatusConflict, "incomplete coverage at the requested revision"}
		case codes.OutOfRange:
			if req.Revision != "" {
				return nil, &workerError{http.StatusGone, "requested revision or coverage expired"}
			}
			fallthrough
		case codes.InvalidArgument:
			return nil, &workerError{http.StatusUnprocessableEntity, "worker does not support the requested window or k"}
		case codes.DeadlineExceeded:
			return nil, context.DeadlineExceeded
		case codes.Unavailable, codes.Canceled:
			return nil, &workerError{http.StatusServiceUnavailable, "worker unavailable or not ready"}
		case codes.ResourceExhausted:
			return nil, &workerError{http.StatusBadGateway, "worker resource or response limit exceeded"}
		default:
			return nil, &workerError{http.StatusBadGateway, "unexpected worker error"}
		}
	}
	if totalBytes.Add(int64(proto.Size(board))) > maxCombinedBytes {
		return nil, &workerError{http.StatusBadGateway, "worker results exceed response size limit"}
	}
	if board.AsOf.CheckValid() != nil || !board.AsOf.AsTime().Equal(req.End.AsTime()) {
		return nil, &workerError{http.StatusBadGateway, "worker returned a different publication time"}
	}
	if strings.TrimSpace(board.MetricId) == "" || len(board.Entries) > int(req.K) {
		return nil, &workerError{http.StatusBadGateway, "invalid worker leaderboard"}
	}
	entries := make([]chronorank.RankEntry[int64], len(board.Entries))
	for i, e := range board.Entries {
		if e == nil || e.Key == nil || e.Score == nil {
			return nil, &workerError{http.StatusBadGateway, "worker entry requires a key and score"}
		}
		if req.PointKey != nil && *e.Key != *req.PointKey {
			return nil, &workerError{http.StatusBadGateway, "worker returned a different point key"}
		}
		metadata, err := chronorank.ParseMetadata(e.MetadataJson)
		if err != nil {
			return nil, &workerError{http.StatusBadGateway, "invalid worker entry metadata"}
		}
		entries[i] = chronorank.RankEntry[int64]{Key: *e.Key, Score: *e.Score, Metadata: metadata}
		if i > 0 {
			prev := entries[i-1]
			if prev.Score < *e.Score || prev.Score == *e.Score && prev.Key >= *e.Key {
				return nil, &workerError{http.StatusBadGateway, "worker ranking out of order"}
			}
		}
	}
	return &rankapi.Board{MetricID: board.MetricId, AsOf: board.AsOf.AsTime(), Entries: entries}, nil
}
