// Dynamic routing separates expected shard membership (durable) from readiness
// and leases (ephemeral). An expired lease makes the scope unavailable until
// the shard returns or an operator retires it after migrating its data.
package query

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/internal/rpcaddr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type member struct {
	instance string
	endpoint workerEndpoint
	conn     *grpc.ClientConn
	client   workerv1.RankingWorkerClient
	until    time.Time
	ready    bool
}

type membership struct {
	members map[string]*member
	version uint64
}

func (s *membership) available(now time.Time) bool {
	for _, m := range s.members {
		if !m.ready || !now.Before(m.until) {
			return false
		}
	}
	return true
}

type registry struct {
	mu     sync.RWMutex
	scopes map[string]*membership
	serial uint64 // unique even when a scope is removed and recreated
	file   string
	ttl    time.Duration
	closed bool
}

// NewDynamic opens the gateway's private membership file or creates it if
// missing. After a restart every expected shard must establish a new lease.
func NewDynamic(stateFile string, ttl, timeout time.Duration) (*Gateway, error) {
	if stateFile == "" || ttl < time.Millisecond || ttl%time.Millisecond != 0 || timeout <= 0 {
		return nil, fmt.Errorf("dynamic routing requires a state file, a positive whole-millisecond lease and a positive query timeout")
	}
	r := &registry{file: stateFile, ttl: ttl, scopes: make(map[string]*membership)}
	if err := r.load(); err != nil {
		return nil, fmt.Errorf("open shard membership: %w", err)
	}
	return &Gateway{registry: r, now: time.Now, timeout: timeout, slots: make(chan struct{}, maxFanout)}, nil
}

func (r *registry) changed(s *membership) {
	r.serial++
	s.version = r.serial
}

var (
	unknownScope = &workerError{http.StatusNotFound, "unknown scope"}
	scopeUnready = &workerError{http.StatusServiceUnavailable, "scope has an unavailable shard"}
)

// resolve pins a set of clients without holding a lock during network I/O.
func (g *Gateway) resolve(scope string) ([]workerv1.RankingWorkerClient, uint64, *workerError) {
	r := g.registry
	if r == nil {
		if clients, ok := g.routes[scope]; ok {
			return clients, 0, nil
		}
		return nil, 0, unknownScope
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, 0, scopeUnready
	}
	s := r.scopes[scope]
	if s == nil {
		return nil, 0, unknownScope
	}
	if !s.available(g.now()) {
		return nil, 0, scopeUnready
	}
	clients := make([]workerv1.RankingWorkerClient, 0, len(s.members))
	for _, m := range s.members {
		clients = append(clients, m.client)
	}
	return clients, s.version, nil
}

// A join, retirement, endpoint change, or interrupted lease during fanout can
// invalidate an otherwise successful merge. Unrelated scopes remain independent.
func (r *registry) current(scope string, version uint64, now func() time.Time) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s := r.scopes[scope]
	return !r.closed && s != nil && s.version == version && s.available(now())
}

func (g *Gateway) Heartbeat(ctx context.Context, q *workerv1.HeartbeatRequest) (*workerv1.HeartbeatResponse, error) {
	if g.shared != nil {
		return g.shared.heartbeat(ctx, q)
	}
	r := g.registry
	if r == nil {
		return nil, status.Error(codes.FailedPrecondition, "worker registration is disabled")
	}
	if q.GetReplicaId() != "" {
		return nil, status.Error(codes.FailedPrecondition, "named replicas require a shared registry")
	}
	if !workerv1.ValidIdentity(q.GetScope()) || !workerv1.ValidIdentity(q.GetShardId()) || !workerv1.ValidIdentity(q.GetInstanceId()) {
		return nil, status.Error(codes.InvalidArgument, "valid scope, shard_id and instance_id are required")
	}
	ep, err := rpcaddr.ParseAdvertised(q.GetEndpoint())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if r.closed {
		return nil, status.Error(codes.Unavailable, "registry is closed")
	}
	now := g.now()
	s := r.scopes[q.Scope]
	if s == nil {
		s = &membership{members: make(map[string]*member)}
	}
	m := s.members[q.ShardId]
	newMember := m == nil
	if newMember {
		m = &member{}
	}
	if now.Before(m.until) && m.instance != q.InstanceId {
		return nil, status.Error(codes.AlreadyExists, "shard has another active instance")
	}
	if m.conn == nil || ep != m.endpoint {
		for id, other := range s.members {
			if id != q.ShardId && other.conn != nil && endpointID(ep) == endpointID(other.endpoint) {
				return nil, status.Error(codes.AlreadyExists, "endpoint belongs to another shard in this scope")
			}
		}
		conn, err := dialWorker(ep)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "configure worker: %v", err)
		}
		// No new shard becomes visible until its membership is durable.
		if newMember {
			r.scopes[q.Scope] = s
			s.members[q.ShardId] = m
			if err := r.save(); err != nil {
				_ = conn.Close()
				delete(s.members, q.ShardId)
				if len(s.members) == 0 {
					delete(r.scopes, q.Scope)
				}
				return nil, status.Errorf(codes.Internal, "persist new shard: %v", err)
			}
		}
		if m.conn != nil {
			_ = m.conn.Close()
		}
		m.conn, m.client, m.endpoint = conn, workerv1.NewRankingWorkerClient(conn), ep
		r.changed(s)
	}
	if m.ready != q.Ready || m.instance != q.InstanceId || !now.Before(m.until) {
		r.changed(s)
	}
	m.instance, m.ready, m.until = q.InstanceId, q.Ready, g.now().Add(r.ttl)
	return &workerv1.HeartbeatResponse{LeaseMillis: r.ttl.Milliseconds()}, nil
}

// Retire persists a deliberate membership change. Empty instance_id is an
// operator request and may remove only a shard with no current lease.
func (g *Gateway) Retire(ctx context.Context, q *workerv1.RetireRequest) (*emptypb.Empty, error) {
	if g.shared != nil {
		return g.shared.retire(ctx, q)
	}
	r := g.registry
	if r == nil {
		return nil, status.Error(codes.FailedPrecondition, "worker registration is disabled")
	}
	if !workerv1.ValidIdentity(q.GetScope()) || !workerv1.ValidIdentity(q.GetShardId()) || q.GetInstanceId() != "" && !workerv1.ValidIdentity(q.GetInstanceId()) {
		return nil, status.Error(codes.InvalidArgument, "valid scope and shard_id are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if r.closed {
		return nil, status.Error(codes.Unavailable, "registry is closed")
	}
	s := r.scopes[q.Scope]
	if s == nil || s.members[q.ShardId] == nil {
		return &emptypb.Empty{}, nil // idempotent after a lost reply
	}
	m := s.members[q.ShardId]
	if q.InstanceId == "" {
		if g.now().Before(m.until) {
			return nil, status.Error(codes.FailedPrecondition, "shard still has an active lease")
		}
	} else if q.InstanceId != m.instance {
		return nil, status.Error(codes.FailedPrecondition, "instance does not own this shard")
	}
	delete(s.members, q.ShardId)
	if len(s.members) == 0 {
		delete(r.scopes, q.Scope)
	}
	if err := r.save(); err != nil {
		s.members[q.ShardId], r.scopes[q.Scope] = m, s
		return nil, status.Errorf(codes.Internal, "persist shard retirement: %v", err)
	}
	r.changed(s)
	if m.conn != nil {
		_ = m.conn.Close()
	}
	return &emptypb.Empty{}, nil
}

func (r *registry) close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	var err error
	for _, s := range r.scopes {
		for _, m := range s.members {
			if m.conn != nil {
				err = errors.Join(err, m.conn.Close())
				m.conn = nil
			}
		}
	}
	return err
}
