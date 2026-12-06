package main

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type certifiedView struct {
	id   string
	cut  readcut.Publication
	view chronorank.MinuteView[int64]
	work recoveryWork
}

// recoveryWork counts sample rows applied by this shard and checkpoint payload
// bytes fetched from PostgreSQL on a cache miss.
type recoveryWork struct {
	method      string
	rows, bytes int
}
type buildFlight struct {
	done chan struct{}
	view certifiedView
	err  error
}
type strictArchive struct {
	archive    *postgresArchive
	layout     string
	live       *replayAnchor           // accessed only by the builder
	flights    map[string]*buildFlight // protected by mu
	manifest   ownership.Manifest
	shard      string
	retention  time.Duration
	periods    []time.Duration
	projection scoreProjection
	lookup     func(context.Context, string, string) (readcut.Publication, error)
	replay     func(context.Context, ownership.Manifest, string, ownership.Cut, time.Time, time.Time, func(sample) error) error
	// At most one materialization and eight admitted cold requests per process.
	// Cache hits proceed independently while another caller builds a revision.
	build   chan struct{}
	waiting chan struct{}
	mu      sync.RWMutex
	recent  []certifiedView
}

func newStrictArchive(binding *workerOwnership, a postgresArchive, retention time.Duration, p scoreProjection, periods ...time.Duration) *strictArchive {
	if binding == nil {
		return nil
	}
	s := &strictArchive{archive: &a, manifest: binding.manifest, shard: binding.id.shardID, retention: retention, periods: slices.Clone(periods), projection: p,
		lookup: func(ctx context.Context, scope, id string) (readcut.Publication, error) {
			return readcut.Load(ctx, binding.db, scope, id)
		},
		replay: a.restoreCut, build: make(chan struct{}, 1), waiting: make(chan struct{}, 8)}
	s.layout = s.layoutID()
	return s
}

func (s *strictArchive) cached(id string) (certifiedView, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, v := range s.recent {
		if v.id == id {
			return v, true
		}
	}
	return certifiedView{}, false
}

func (s *strictArchive) generation(ctx context.Context, id string) (certifiedView, error) {
	expires, err := readcut.Expiry(id)
	if err != nil || !time.Now().Before(expires) {
		return certifiedView{}, status.Error(codes.OutOfRange, "unknown or expired publication")
	}
	if v, ok := s.cached(id); ok {
		return v, nil
	}
	select {
	case s.waiting <- struct{}{}:
		defer func() { <-s.waiting }()
	default:
		return certifiedView{}, status.Error(codes.Unavailable, "archive reader busy")
	}
	s.mu.Lock()
	if flight := s.flights[id]; flight != nil {
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return certifiedView{}, status.FromContextError(ctx.Err()).Err()
		case <-flight.done:
			return flight.view, flight.err
		}
	}
	if s.flights == nil {
		s.flights = make(map[string]*buildFlight)
	}
	f := &buildFlight{done: make(chan struct{})}
	s.flights[id] = f
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.flights, id)
		close(f.done)
		s.mu.Unlock()
	}()
	select {
	case s.build <- struct{}{}:
		defer func() { <-s.build }()
		if f.view, _ = s.cached(id); f.view.id == "" {
			f.view, f.err = s.materialize(ctx, id)
		}
	case <-ctx.Done():
		f.err = status.FromContextError(ctx.Err()).Err()
	}
	return f.view, f.err
}

func (s *strictArchive) materialize(ctx context.Context, id string) (certifiedView, error) {
	c, err := s.lookup(ctx, s.manifest.Scope, id)
	if ctx.Err() != nil {
		return certifiedView{}, status.FromContextError(ctx.Err()).Err()
	}
	if err != nil {
		if errors.Is(err, readcut.ErrExpired) {
			return certifiedView{}, status.Error(codes.OutOfRange, "publication expired")
		}
		return certifiedView{}, status.Error(codes.Unavailable, "publication registry unavailable or missing revision")
	}
	if c.ID() != id || c.Validate(s.manifest) != nil || c.Metric != s.projection.id {
		return certifiedView{}, status.Error(codes.FailedPrecondition, "publication differs from worker epoch or projection")
	}
	start := s.start(c)
	if !fitsArchiveTime(start) || !fitsArchiveTime(c.End) {
		return certifiedView{}, status.Error(codes.OutOfRange, "interval exceeds archive nanosecond range")
	}
	work := recoveryWork{method: "full"}
	var base *replayAnchor
	var rank *chronorank.MinuteRanker[int64]
	if s.archive != nil {
		if s.live != nil && s.compatible(s.live.pos, c) {
			base, s.live = s.live, nil // never expose a partially applied target on retry
			work.method = "memory"
		} else {
			base, work.bytes = s.loadAnchor(ctx, c)
			if ctx.Err() != nil {
				return certifiedView{}, status.FromContextError(ctx.Err()).Err()
			}
			if base != nil {
				work.method = "postgres"
			}
		}
	}
	if base != nil {
		rank = base.rank
	} else {
		rank, err = chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{MillisecondPrecision: true, Retention: s.retention, Windows: s.periods, MaxK: rankapi.MaxK})
		if err != nil {
			return certifiedView{}, status.Error(codes.FailedPrecondition, "unsupported certified retention")
		}
	}
	// Drop scores and key metadata below the target floor before admitting
	// late corrections. A key can acquire new metadata after fully expiring.
	if base == nil || c.End.After(base.pos.Cut.End) {
		if err = rank.Publish(c.End); err != nil {
			return certifiedView{}, status.Error(codes.Internal, "cannot initialize publication")
		}
	}
	batch := make([]chronorank.WindowEvent[int64], 0, 512)
	flush := func() error { _, e := rank.WriteBatch(batch); batch = batch[:0]; return e }
	apply := func(sample sample) error {
		work.rows++
		if err := sample.validate(); err != nil {
			return err
		}
		score, err := s.projection.score(sample)
		if err != nil {
			return err
		}
		event := chronorank.WindowEvent[int64]{At: sample.At, Key: sample.Flow, Score: score, Metadata: sample.Metadata}
		batch = append(batch, event)
		event.Group = sample.Tenant
		batch = append(batch, event)
		if len(batch) == cap(batch) {
			return flush()
		}
		return nil
	}
	if base != nil {
		err = s.archive.restoreAfter(ctx, s.manifest, s.shard, &base.pos, c.Offsets, start, c.End, apply)
	} else {
		err = s.replay(ctx, s.manifest, s.shard, c.Offsets, start, c.End, apply)
	}
	if err == nil {
		err = flush()
	}
	if err == nil {
		err = rank.PublishWithWatermark(c.End, c.Watermark)
	}
	if ctx.Err() != nil {
		return certifiedView{}, status.FromContextError(ctx.Err()).Err()
	}
	if err != nil {
		return certifiedView{}, status.Error(codes.FailedPrecondition, "archive cannot establish complete publication")
	}
	if s.archive != nil {
		a := &replayAnchor{pos: replayPosition{Layout: s.layout, Cut: c}, rank: rank}
		if base != nil {
			a.lastAttempt = base.lastAttempt
		}
		if shouldSaveAnchor(a.lastAttempt, c) {
			// Persistence is best effort. Missing tables, read-only credentials
			// and oversized states still have a correct archive replay path.
			_ = s.saveAnchor(ctx, a)
			a.lastAttempt = &a.pos
		}
		if ctx.Err() != nil {
			return certifiedView{}, status.FromContextError(ctx.Err()).Err()
		}
		s.live = a
	}
	if !time.Now().Before(c.Expires) {
		return certifiedView{}, status.Error(codes.OutOfRange, "publication expired")
	}
	v := certifiedView{id: id, cut: c, view: rank.View(), work: work}
	s.mu.Lock()
	if len(s.recent) == 2 {
		s.recent = s.recent[1:]
	}
	s.recent = append(s.recent, v)
	s.mu.Unlock()
	return v, nil
}

func (w *rankingWorker) strictRead(ctx context.Context, q *workerv1.TopKRequest, start, end time.Time) (*workerv1.TopKResponse, error) {
	s := w.strict
	if s == nil || q.Scope != w.scope || q.Revision == "" || q.OwnershipEpoch != s.manifest.Epoch {
		return nil, status.Error(codes.FailedPrecondition, "worker ownership or revision unavailable")
	}
	if q.PointKey != nil && (q.GetPointKey() == "" || q.K != 1 || s.manifest.Owner(q.GetTenant(), *q.PointKey) != s.shard) {
		return nil, status.Error(codes.FailedPrecondition, "wrong point owner or malformed point query")
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}
	v, err := s.generation(ctx, q.Revision)
	if err != nil {
		return nil, err
	}
	if start.Before(v.cut.End.Add(-s.retention)) || start.Before(v.cut.Start) {
		return nil, status.Error(codes.OutOfRange, "requested interval expired")
	}
	if v.cut.Covers(start, end) != nil || v.view.Coverage(start, end) != nil {
		return nil, status.Error(codes.FailedPrecondition, "coverage incomplete at this revision")
	}
	response := &workerv1.TopKResponse{Scope: w.scope, ShardId: w.shardID, ReplicaId: w.replicaID, InstanceId: w.instanceID,
		Start: q.Start, AsOf: timestamppb.New(end), MetricId: w.metricID, Revision: q.Revision, OwnershipEpoch: q.OwnershipEpoch, Complete: true}
	add := func(e chronorank.RankEntry[int64]) {
		response.Entries = append(response.Entries, &workerv1.RankEntry{Key: &e.Key, Score: &e.Score, MetadataJson: e.Metadata.Bytes()})
	}
	if q.PointKey != nil {
		e, found, err := v.view.Lookup(q.GetTenant(), *q.PointKey, start, end)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, "point unavailable")
		}
		if found {
			add(e)
		}
	} else {
		top, err := v.view.Range(q.GetTenant(), start, end)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, "range unavailable")
		}
		for i := 0; i < min(int(q.K), top.Len()); i++ {
			add(top.At(i))
		}
	}
	if !time.Now().Before(v.cut.Expires) {
		return nil, status.Error(codes.OutOfRange, "publication expired")
	}
	return response, ctx.Err()
}
