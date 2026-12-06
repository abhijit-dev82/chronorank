package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/abhijit-dev82/chronorank/services/ownership"
)

// Each managed replica consumes the common topic independently. Observe even
// other owners' records so every replica can certify the same source vector.
type workerOwnership struct {
	manifest ownership.Manifest
	db       *sql.DB
	id       workerIdentity
}

func bindOwnership(ctx context.Context, dsn string, id workerIdentity, topic string, epoch int64, serving bool) (*workerOwnership, error) {
	if epoch == 0 {
		return nil, nil
	}
	if dsn == "" || id.scope == "" || epoch < 0 || (serving && (id.replicaID == "" || id.instanceID == "")) {
		return nil, errors.New("managed ownership requires a registry DSN, scope, positive epoch, and registered replicas when serving")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	m, err := ownership.At(ctx, db, id.scope, epoch)
	if err == nil && (m.Topic != topic || (serving && !slices.Contains(m.Owners, id.shardID))) {
		err = errors.New("worker topic or shard does not match staged ownership")
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return &workerOwnership{manifest: m, db: db, id: id}, nil
}

func (b *workerOwnership) admit(s sample) (bool, error) {
	if b == nil {
		return true, nil
	}
	return b.manifest.Admit(b.manifest.Topic, b.id.shardID, s.Tenant, s.Flow, s.partition)
}

func (b *workerOwnership) progress(ctx context.Context, next cursors) error {
	if b == nil {
		return nil
	}
	return ownership.Report(ctx, b.db, b.manifest, b.id.shardID, b.id.replicaID, b.id.instanceID, ownership.Cut(next))
}

type ownedSource struct {
	source
	m ownership.Manifest
}

func (s ownedSource) bounds(ctx context.Context) (bounds, error) {
	b, err := s.source.bounds(ctx)
	if err != nil {
		return nil, err
	}
	if len(b) != len(s.m.Owners) {
		return nil, errors.New("Kafka partition count differs from staged ownership")
	}
	for p := range s.m.Owners {
		if _, ok := b[p]; !ok {
			return nil, fmt.Errorf("missing Kafka source partition %d", p)
		}
	}
	return b, nil
}

func (b *workerOwnership) source(s source) source {
	if b == nil {
		return s
	}
	return ownedSource{source: s, m: b.manifest}
}
