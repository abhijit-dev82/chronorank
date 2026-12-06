package query

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type routeAuthority interface {
	route(context.Context, string, time.Time) (int64, int64, []pgShard, error)
	publication(context.Context, string, string) (readcut.Publication, error)
	manifest(context.Context, string, int64) (ownership.Manifest, error)
}

func (s *pgStore) publication(ctx context.Context, scope, id string) (readcut.Publication, error) {
	return readcut.Load(ctx, s.db, scope, id)
}
func (s *pgStore) manifest(ctx context.Context, scope string, epoch int64) (ownership.Manifest, error) {
	return ownership.At(ctx, s.db, scope, epoch)
}

type strictPlan struct {
	publication readcut.Publication
	manifest    ownership.Manifest
	membership  int64
	shards      []pgShard
	expires     time.Time // cache only; the immutable publication has its own expiry
}
type routeKey struct{ scope, id string }
type strictGateway struct {
	limiter                   rpcLimiter
	authority                 routeAuthority
	admission                 chan struct{}
	handles                   chan struct{}
	mu                        sync.Mutex
	cache                     map[routeKey]strictPlan
	queueNanos, registryReads atomic.Int64
}

func newStrictGateway(a routeAuthority) *strictGateway {
	return &strictGateway{authority: a, admission: make(chan struct{}, 32), handles: make(chan struct{}, 8), cache: make(map[routeKey]strictPlan)}
}

var errOwnershipChanged = &workerError{http.StatusConflict, "ownership epoch changed"}

func (s *strictGateway) plan(ctx context.Context, key routeKey, now time.Time) (strictPlan, error) {
	s.mu.Lock()
	plan, ok := s.cache[key]
	s.mu.Unlock()
	if ok && now.Before(plan.expires) {
		return plan, nil
	}
	var err error
	s.registryReads.Add(1)
	plan.publication, err = s.authority.publication(ctx, key.scope, key.id)
	if err != nil {
		return strictPlan{}, err
	}
	s.registryReads.Add(1)
	plan.manifest, err = s.authority.manifest(ctx, key.scope, plan.publication.Epoch)
	if err != nil {
		return strictPlan{}, err
	}
	if err = plan.publication.Validate(plan.manifest); err != nil {
		return strictPlan{}, scopeUnready
	}
	var epoch int64
	s.registryReads.Add(1)
	epoch, plan.membership, plan.shards, err = s.authority.route(ctx, key.scope, plan.publication.Expires)
	if err != nil {
		return strictPlan{}, err
	}
	if epoch != plan.manifest.Epoch {
		return strictPlan{}, errOwnershipChanged
	}
	plan.expires = now.Add(250 * time.Millisecond)
	s.mu.Lock()
	if len(s.cache) >= 256 { // evict oldest; entries contain immutable plans only
		var oldest routeKey
		var when time.Time
		for k, v := range s.cache {
			if when.IsZero() || v.expires.Before(when) {
				when, oldest = v.expires, k
			}
		}
		delete(s.cache, oldest)
	}
	s.cache[key] = plan
	s.mu.Unlock()
	return plan, nil
}
func (s *strictGateway) forget(key routeKey) { s.mu.Lock(); delete(s.cache, key); s.mu.Unlock() }

type strictResult struct {
	Scope     string    `json:"scope"`
	Group     string    `json:"group,omitempty"`
	Start     time.Time `json:"start"`
	End       time.Time `json:"end"`
	Revision  string    `json:"revision"`
	Epoch     int64     `json:"ownership_epoch"`
	Watermark time.Time `json:"watermark"`
	Complete  bool      `json:"complete"`
	Found     *bool     `json:"found,omitempty"`
	rankapi.Board
}

// A point consults only its authoritative owner. Other owners' availability
// cannot change the score of that key. A board requires every logical owner.
func selectOwners(p strictPlan, req *workerv1.TopKRequest) ([]pgShard, error) {
	needed := make(map[string]bool)
	if req.PointKey != nil {
		needed[p.manifest.Owner(req.GetTenant(), *req.PointKey)] = true
	} else {
		for _, owner := range p.manifest.Owners {
			needed[owner] = true
		}
	}
	selected := make([]pgShard, 0, len(needed))
	for _, s := range p.shards {
		if !needed[s.ID] {
			continue
		}
		if len(s.Replicas) == 0 {
			return nil, scopeUnready
		}
		selected = append(selected, s)
		delete(needed, s.ID)
	}
	if len(needed) != 0 || len(selected) == 0 {
		return nil, scopeUnready
	}
	return selected, nil
}
func (g *Gateway) strictRead(ctx context.Context, req *workerv1.TopKRequest, end time.Time) (strictResult, error) {
	return g.strictReadPinned(ctx, req, end, nil)
}

func (g *Gateway) strictReadPinned(ctx context.Context, req *workerv1.TopKRequest, end time.Time, pin *memberPin) (strictResult, error) {
	s := g.strict
	if s == nil {
		return strictResult{}, &workerError{http.StatusServiceUnavailable, "strict reads require a shared ownership registry"}
	}
	select {
	case s.admission <- struct{}{}:
		defer func() { <-s.admission }()
	default:
		return strictResult{}, &workerError{http.StatusTooManyRequests, "query queue full"}
	}
	key := routeKey{req.Scope, req.Revision}
	expires, err := readcut.Expiry(key.id)
	if err != nil {
		return strictResult{}, err
	}
	if !g.now().Before(expires) {
		return strictResult{}, readcut.ErrExpired
	}
	plan, err := s.plan(ctx, key, g.now())
	if err != nil {
		return strictResult{}, err
	}
	if pin != nil && (plan.membership != pin.Membership || plan.manifest.Epoch != pin.Epoch) {
		s.forget(key)
		return strictResult{}, scopeUnready
	}
	if end.IsZero() {
		end = plan.publication.End
	}
	req.End = timestamppb.New(end)
	start, end, err := req.Bounds()
	if err != nil {
		return strictResult{}, &workerError{http.StatusBadRequest, err.Error()}
	}
	if err = plan.publication.Covers(start, end); err != nil {
		return strictResult{}, err
	}
	req.OwnershipEpoch = plan.manifest.Epoch
	shards, err := selectOwners(plan, req)
	if err != nil {
		s.forget(key)
		return strictResult{}, err
	}
	calls := make([]shardCall, len(shards))
	clients := make([]workerv1.RankingWorkerClient, len(shards))
	for i, shard := range shards {
		calls[i] = shardCall{manifest: &plan.manifest, shard: shard, channels: &g.channels}
		clients[i] = &calls[i]
	}
	var totalBytes atomic.Int64
	boards, err := g.scatter(ctx, clients, req, &totalBytes)
	if err != nil {
		s.forget(key)
		return strictResult{}, err
	}
	contributors, err := s.validatePlan(ctx, key, plan, req)
	if err != nil {
		s.forget(key)
		return strictResult{}, err
	}
	if !sameContributors(calls, contributors) {
		// A worker may finish immediately before its readiness lease is withdrawn.
		// Replace only those contributions; retain the original cut and RPC budget.
		s.forget(key)
		var retry []workerv1.RankingWorkerClient
		var indexes []int
		for i, c := range contributors {
			if slices.Contains(c.Replicas, calls[i].accepted) {
				continue
			}
			if calls[i].attempts >= 2 || len(c.Replicas) == 0 {
				return strictResult{}, scopeUnready
			}
			calls[i].shard = pgShard{ID: c.ID, Replicas: c.Replicas[:1]}
			retry = append(retry, &calls[i])
			indexes = append(indexes, i)
		}
		replacements, err := g.scatter(ctx, retry, req, &totalBytes)
		if err != nil {
			return strictResult{}, err
		}
		for j, i := range indexes {
			boards[i] = replacements[j]
		}
		contributors, err = s.validatePlan(ctx, key, plan, req)
		if err != nil {
			return strictResult{}, err
		}
		if !sameContributors(calls, contributors) {
			return strictResult{}, scopeUnready
		}
	}
	board, err := mergeBoards(ctx, boards, req)
	if err != nil {
		return strictResult{}, err
	}
	if board.MetricID != plan.publication.Metric {
		return strictResult{}, &workerError{http.StatusBadGateway, "worker projection differs from publication"}
	}
	if !g.now().Before(expires) {
		return strictResult{}, readcut.ErrExpired
	}
	out := strictResult{Scope: req.Scope, Group: req.GetTenant(), Start: start, End: end, Revision: req.Revision, Epoch: plan.manifest.Epoch, Watermark: plan.publication.Watermark, Complete: true, Board: *board}
	if req.PointKey != nil {
		found := len(board.Entries) == 1
		out.Found = &found
	}
	return out, ctx.Err()
}

// validatePlan fences the result against a fresh writable-primary snapshot.
// Membership and ownership changes invalidate the whole query.
func (s *strictGateway) validatePlan(ctx context.Context, key routeKey, plan strictPlan, req *workerv1.TopKRequest) ([]pgShard, error) {
	s.registryReads.Add(1)
	epoch, membership, shards, err := s.authority.route(ctx, key.scope, plan.publication.Expires)
	if err != nil {
		return nil, err
	}
	if epoch != req.OwnershipEpoch || membership != plan.membership {
		return nil, &workerError{http.StatusServiceUnavailable, "ownership or membership changed during query"}
	}
	plan.shards = shards
	return selectOwners(plan, req)
}

func (g *Gateway) serveStrict(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		replyError(w, http.StatusMethodNotAllowed, "use GET")
		return
	}
	p, err := url.ParseQuery(r.URL.RawQuery)
	point := r.URL.Path == "/v2/point"
	if err != nil {
		replyError(w, 400, "invalid query encoding")
		return
	}
	for k, v := range p {
		valid := k == "scope" || k == "revision" || k == "window" || k == "group" || k == "start" || k == "end" || k == "key" && point || k == "k" && !point
		if !valid || len(v) != 1 || v[0] == "" || !utf8.ValidString(v[0]) {
			replyError(w, 400, "invalid or repeated query parameter")
			return
		}
	}
	if !workerv1.ValidIdentity(p.Get("scope")) || p.Get("revision") == "" || point && p.Get("key") == "" {
		replyError(w, 400, "provide scope, revision and a key for point reads")
		return
	}
	start, end, minutes, err := parseStrictInterval(p)
	if err != nil {
		replyError(w, 400, err.Error())
		return
	}
	k, err := parseStrictK(p)
	if err != nil {
		replyError(w, 400, err.Error())
		return
	}
	req := &workerv1.TopKRequest{Scope: p.Get("scope"), WindowMinutes: minutes, K: uint32(k), Revision: p.Get("revision")}
	if !start.IsZero() {
		req.Start = timestamppb.New(start)
	}
	if p.Has("group") {
		group := p.Get("group")
		req.Tenant = &group
	}
	if point {
		key := p.Get("key")
		req.PointKey = &key
		req.K = 1
	}
	ctx, cancel := context.WithTimeout(r.Context(), g.timeout)
	defer cancel()
	out, err := g.strictRead(ctx, req, end)
	if err != nil {
		var e *workerError
		switch {
		case errors.As(err, &e):
			replyError(w, e.status, e.text)
		case errors.Is(err, readcut.ErrExpired):
			replyError(w, 410, err.Error())
		case errors.Is(err, readcut.ErrUnknown), errors.Is(err, sql.ErrNoRows):
			replyError(w, 404, "unknown publication")
		case errors.Is(err, readcut.ErrIncomplete):
			replyError(w, 409, err.Error())
		case errors.Is(ctx.Err(), context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded):
			replyError(w, 504, "query deadline exceeded")
		default:
			replyError(w, 503, "shared registry or worker unavailable")
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
