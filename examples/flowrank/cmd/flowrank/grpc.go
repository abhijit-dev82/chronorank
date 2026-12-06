package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type rankingWorker struct {
	workerv1.UnimplementedRankingWorkerServer
	workerIdentity
	strict   *strictArchive
	rank     workerRanker
	ready    *atomic.Bool
	metricID string
}

func newRPCServer(rank workerRanker, ready *atomic.Bool, metricID string, identity workerIdentity, certFile, keyFile string) (*grpc.Server, error) {
	return newWorkerServer(rank, ready, metricID, identity, certFile, keyFile, nil)
}

func newWorkerServer(rank workerRanker, ready *atomic.Bool, metricID string, identity workerIdentity, certFile, keyFile string, strict *strictArchive) (*grpc.Server, error) {
	var options []grpc.ServerOption
	if (certFile == "") != (keyFile == "") {
		return nil, errors.New("configure both -grpc-cert and -grpc-key for TLS")
	}
	if certFile != "" {
		creds, err := credentials.NewServerTLSFromFile(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("load gRPC server credentials: %w", err)
		}
		options = append(options, grpc.Creds(creds))
	}
	server := grpc.NewServer(options...)
	workerv1.RegisterRankingWorkerServer(server, &rankingWorker{workerIdentity: identity, rank: rank, strict: strict, ready: ready, metricID: metricID})
	return server, nil
}

var errMinuteUnavailable = errors.New("requested minute unavailable")

// Both internal transports pin the same generation for its end and scores.
func pinnedTop(rank workerRanker, tenant string, width time.Duration, end time.Time) (chronorank.Snapshot[int64], error) {
	view := rank.View()
	if !view.AsOf().Equal(end) {
		return chronorank.Snapshot[int64]{}, errMinuteUnavailable
	}
	return view.Top(tenant, width)
}

func (w *rankingWorker) TopK(ctx context.Context, q *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
	if q.GetScope() != "" && w.scope != "" && q.Scope != w.scope {
		return nil, status.Error(codes.FailedPrecondition, "worker does not serve the requested scope")
	}
	if !w.ready.Load() {
		return nil, status.Error(codes.Unavailable, "rebuilding")
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if err := q.GetEnd().CheckValid(); err != nil {
		return nil, status.Error(codes.InvalidArgument, "valid end timestamp required")
	}
	end := q.End.AsTime()
	if end.IsZero() || end.Second() != 0 || end.Nanosecond() != 0 {
		return nil, status.Error(codes.InvalidArgument, "end must be a UTC minute boundary")
	}
	if q.WindowMinutes < 1 || q.WindowMinutes > math.MaxInt64/int64(time.Minute) {
		return nil, status.Error(codes.InvalidArgument, "window_minutes must be positive and fit in a Go duration")
	}
	if q.K < 1 || q.K > rankapi.MaxK {
		return nil, status.Errorf(codes.InvalidArgument, "k must be between 1 and %d", rankapi.MaxK)
	}
	if q.Tenant != nil && *q.Tenant == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant must be nonempty when present")
	}

	if w.strict != nil || q.Revision != "" || q.PointKey != nil || q.OwnershipEpoch != 0 {
		return w.strictRead(ctx, q)
	}
	top, err := pinnedTop(w.rank, q.GetTenant(), time.Duration(q.WindowMinutes)*time.Minute, end)
	if errors.Is(err, errMinuteUnavailable) {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	response := &workerv1.TopKResponse{
		Scope: w.scope, ShardId: w.shardID, ReplicaId: w.replicaID, InstanceId: w.instanceID,
		AsOf: timestamppb.New(end), MetricId: w.metricID, Entries: make([]*workerv1.RankEntry, min(int(q.K), top.Len())),
	}
	for i := range response.Entries {
		entry := top.At(i)
		response.Entries[i] = &workerv1.RankEntry{Key: &entry.Key, Score: &entry.Score, MetadataJson: entry.Metadata.Bytes()}
	}
	return response, nil
}
