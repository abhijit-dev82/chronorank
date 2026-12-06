package query

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewShared starts a gateway using PostgreSQL for the expected shard set and
// replica leases. Other gateways connected to the same database see the same
// committed registry. Query deadlines include both registry reads and RPCs.
func NewShared(ctx context.Context, dsn string, ttl, timeout time.Duration) (*Gateway, error) {
	if timeout <= 0 || ttl < time.Millisecond || ttl%time.Millisecond != 0 {
		return nil, errors.New("shared routing requires a positive timeout and a positive whole-millisecond lease")
	}
	store, err := openPGStore(ctx, dsn, ttl)
	if err != nil {
		return nil, err
	}
	return &Gateway{strict: newStrictGateway(store), shared: store, now: time.Now, timeout: timeout, slots: make(chan struct{}, maxFanout)}, nil
}

// Ready reports whether this gateway can reach its routing authority. A single
// shard outage only affects that shard's scope and should not evict the gateway.
func (g *Gateway) Ready(ctx context.Context) error {
	if g.shared != nil {
		return g.shared.ping(ctx)
	}
	return nil
}

func (g *Gateway) sharedTop(ctx context.Context, request *workerv1.TopKRequest) (*rankapi.Board, error) {
	if s := g.strict; s != nil {
		select {
		case s.admission <- struct{}{}:
			defer func() { <-s.admission }()
		default:
			return nil, &workerError{http.StatusTooManyRequests, "query queue full"}
		}
	}
	revision, shards, err := g.snapshot(ctx, request.Scope)
	if err != nil {
		return nil, err
	}
	if len(shards) == 0 {
		return nil, unknownScope
	}
	// Each client here represents a logical shard. The scatter/gather routine
	// receives exactly one result slot per shard, regardless of replica count.
	calls := make([]shardCall, len(shards))
	clients := make([]workerv1.RankingWorkerClient, len(shards))
	for i, shard := range shards {
		if len(shard.Replicas) == 0 {
			return nil, scopeUnready
		}
		calls[i] = shardCall{shard: shard, channels: &g.channels}
		clients[i] = &calls[i]
	}
	board, err := g.gather(ctx, clients, request)
	if err != nil {
		return nil, err
	}
	currentRevision, current, err := g.snapshot(ctx, request.Scope)
	if err != nil {
		return nil, err
	}
	// Check the instance that actually supplied each board. Independent heartbeats
	// and a sibling replica going offline do not invalidate an accepted board.
	if revision != currentRevision || !sameContributors(calls, current) {
		return nil, &workerError{http.StatusServiceUnavailable, "shard membership or contributing replica changed during query"}
	}
	return board, ctx.Err()
}

func (g *Gateway) snapshot(ctx context.Context, scope string) (int64, []pgShard, error) {
	if g.strict != nil {
		g.strict.registryReads.Add(1)
	}
	epoch, revision, shards, err := g.shared.route(ctx, scope, time.Time{})
	if err == nil && epoch > 0 {
		return 0, nil, &workerError{http.StatusConflict, "managed scope requires a certified /v2 query"}
	}
	if err == nil {
		return revision, shards, nil
	}
	if ctx.Err() != nil {
		return 0, nil, ctx.Err()
	}
	return 0, nil, &workerError{http.StatusServiceUnavailable, "shared shard registry unavailable"}
}

func sameContributors(calls []shardCall, current []pgShard) bool {
	if len(calls) != len(current) {
		return false
	}
	// Both database snapshots use the same ordering by logical shard ID.
	for i, shard := range current {
		if calls[i].shard.ID != shard.ID || !slices.Contains(shard.Replicas, calls[i].accepted) {
			return false
		}
	}
	return true
}

// shardCall belongs to a single query. gather invokes TopK once for this
// logical shard, and the handler reads accepted only after gather has joined.
type shardCall struct {
	manifest *ownership.Manifest
	shard    pgShard
	channels *replicaChannels
	accepted pgReplica
	attempts int
}

func (s *shardCall) TopK(ctx context.Context, req *workerv1.TopKRequest, opts ...grpc.CallOption) (*workerv1.TopKResponse, error) {
	var lastErr error
	replicas := s.shard.Replicas
	if req.Revision != "" {
		replicas = replicas[:min(2, len(replicas))]
	}
	for i, replica := range replicas {
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		// Divide the remaining budget across untried replicas. A stalled first
		// RPC cannot use the caller's entire deadline. Fast failures retry now.
		attempt := ctx
		var cancel context.CancelFunc
		left := len(replicas) - i
		if deadline, ok := ctx.Deadline(); ok && left > 1 {
			attempt, cancel = context.WithTimeout(ctx, time.Until(deadline)/time.Duration(left))
		}
		s.attempts++
		board, err := s.channels.call(attempt, replica.Endpoint, req, opts...)
		if cancel != nil {
			cancel()
		}
		if err != nil {
			switch status.Code(err) {
			case codes.InvalidArgument, codes.Unimplemented:
				if req.Start == nil {
					return nil, err
				}
				// A minute-only worker can reject the exact bounds before it
				// examines the revision. Try a sibling with the identical request.
				lastErr = status.Error(codes.Unimplemented, "replica does not support certified millisecond intervals")
				continue
			case codes.FailedPrecondition:
				if req.Revision == "" {
					return nil, err
				}
				lastErr = err
				continue
			case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
				lastErr = err
				continue
			default:
				return nil, err
			}
		}
		if board.GetScope() != req.Scope || board.GetShardId() != s.shard.ID ||
			board.GetReplicaId() != replica.ID || !workerv1.ValidIdentity(board.GetInstanceId()) {
			return nil, status.Error(codes.DataLoss, "worker returned a different replica identity")
		}
		if board.InstanceId != replica.Instance {
			// A restarted pod may already answer on its predecessor's DNS
			// address while the registry still has the old instance's lease.
			lastErr = status.Error(codes.Unavailable, "replica instance changed")
			continue
		}
		if req.Start != nil && (board.Start.CheckValid() != nil || !board.Start.AsTime().Equal(req.Start.AsTime()) ||
			board.AsOf.CheckValid() != nil || !board.AsOf.AsTime().Equal(req.End.AsTime())) {
			lastErr = status.Error(codes.Unimplemented, "replica did not certify the exact requested interval")
			continue
		}
		if req.Revision != "" && (!board.GetComplete() || board.GetRevision() != req.Revision || board.GetOwnershipEpoch() != req.OwnershipEpoch) {
			lastErr = status.Error(codes.FailedPrecondition, "replica cannot serve the pinned revision")
			continue
		}
		if s.manifest != nil {
			for _, entry := range board.Entries {
				if entry.GetKey() == "" || s.manifest.Owner(req.GetTenant(), entry.GetKey()) != s.shard.ID {
					return nil, status.Error(codes.DataLoss, "worker returned a key owned by another shard")
				}
			}
		}
		s.accepted = replica
		return board, nil
	}
	return nil, lastErr // callers ensure at least one replica
}
