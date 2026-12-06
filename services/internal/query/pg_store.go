package query

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/internal/rpcaddr"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"github.com/lib/pq"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

//go:embed pg_store.sql
var pgSchema string

type pgStore struct {
	db        *sql.DB
	ttl       time.Duration
	handleKey []byte
}

type pgShard struct {
	ID       string
	Replicas []pgReplica
}

type pgReplica struct {
	ID, Instance string
	Endpoint     workerEndpoint
}

// Never serve discovery reads against a standby whose lease or membership
// changes may lag the primary. Use the same check for readiness and snapshots.
const writablePrimary = "(NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean)"

func openPGStore(ctx context.Context, dsn string, ttl time.Duration) (*pgStore, error) {
	if dsn == "" || ttl < time.Millisecond || ttl%time.Millisecond != 0 {
		return nil, errors.New("shared registry requires a PostgreSQL DSN and a positive whole-millisecond lease")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, errors.New("invalid registry database configuration")
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	s := &pgStore{db: db, ttl: ttl}
	if err := ownership.Init(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := s.initialize(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *pgStore) initialize(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err == nil {
		defer tx.Rollback()
		// PostgreSQL CREATE IF NOT EXISTS alone does not serialize concurrent
		// catalog creation. All gateway processes use the same migration lock.
		_, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(617491880016::bigint)")
	}
	if err == nil {
		_, err = tx.ExecContext(ctx, pgSchema+";"+readcut.Schema)
	}
	if err == nil {
		s.handleKey, err = initializeHandleSigner(ctx, tx)
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		// Preserve SQLSTATE for operational diagnosis without printing a DSN,
		// which can include credentials in connection/configuration errors.
		var pe *pq.Error
		if errors.As(err, &pe) {
			return fmt.Errorf("initialize PostgreSQL registry: SQLSTATE %s", pe.Code)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("could not initialize PostgreSQL registry on a writable primary")
	}
	return nil
}

func (s *pgStore) close() error { return s.db.Close() }

func (s *pgStore) ping(ctx context.Context) error {
	var writable bool
	if err := s.db.QueryRowContext(ctx, "SELECT "+writablePrimary).Scan(&writable); err != nil || !writable {
		return status.Error(codes.Unavailable, "writable registry unavailable")
	}
	return nil
}

// mutate serializes membership decisions across pods for one scope. Different
// scopes use different transaction-scoped locks (a hash collision merely
// serializes two scopes). PostgreSQL releases a lock at commit or rollback.
func (s *pgStore) mutate(ctx context.Context, scope string, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err == nil {
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(1129468498, hashtext($1))", scope)
	}
	if err == nil {
		err = fn(tx)
	}
	if err == nil {
		err = tx.Commit()
	}
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	var pe *pq.Error
	if errors.As(err, &pe) && pe.Code == "23505" {
		return status.Error(codes.AlreadyExists, "endpoint belongs to another registered replica in this scope")
	}
	return status.Error(codes.Unavailable, "cannot update shared registry")
}

func (s *pgStore) heartbeat(ctx context.Context, q *workerv1.HeartbeatRequest) (*workerv1.HeartbeatResponse, error) {
	if !workerv1.ValidIdentity(q.GetScope()) || !workerv1.ValidIdentity(q.GetShardId()) ||
		!workerv1.ValidIdentity(q.GetInstanceId()) || !workerv1.ValidIdentity(q.GetReplicaId()) {
		return nil, status.Error(codes.InvalidArgument, "valid scope, shard_id, replica_id and instance_id are required")
	}
	ep, err := rpcaddr.ParseAdvertised(q.GetEndpoint())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	err = s.mutate(ctx, q.Scope, func(tx *sql.Tx) error {
		// Expiry frees a replica name and its advertised endpoint for a new
		// owner, while the logical shard row remains required for queries.
		if _, err := tx.ExecContext(ctx, `DELETE FROM chronorank_registry.replicas
			WHERE scope=$1 AND expires_at <= statement_timestamp()`, q.Scope); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO chronorank_registry.scopes (scope,revision)
			VALUES ($1,0) ON CONFLICT DO NOTHING`, q.Scope); err != nil {
			return err
		}
		added, err := tx.ExecContext(ctx, `INSERT INTO chronorank_registry.shards (scope,shard_id)
			VALUES ($1,$2) ON CONFLICT DO NOTHING`, q.Scope, q.ShardId)
		if err != nil {
			return err
		}
		if n, _ := added.RowsAffected(); n == 1 {
			if err := advanceRevision(ctx, tx, q.Scope); err != nil {
				return err
			}
		}
		updated, err := tx.ExecContext(ctx, `INSERT INTO chronorank_registry.replicas AS r
			(scope,shard_id,replica_id,instance_id,endpoint_key,address,use_tls,ready,expires_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,statement_timestamp()+$9::bigint * interval '1 millisecond')
			ON CONFLICT (scope,shard_id,replica_id) DO UPDATE SET
			endpoint_key=EXCLUDED.endpoint_key, address=EXCLUDED.address, use_tls=EXCLUDED.use_tls,
			ready=EXCLUDED.ready, expires_at=EXCLUDED.expires_at
			WHERE r.instance_id=EXCLUDED.instance_id`, q.Scope, q.ShardId, q.ReplicaId, q.InstanceId,
			endpointID(ep), ep.Address, ep.TLS, q.Ready, s.ttl.Milliseconds())
		if err != nil {
			return err
		}
		if n, _ := updated.RowsAffected(); n == 0 {
			return status.Error(codes.AlreadyExists, "replica has another active instance")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &workerv1.HeartbeatResponse{LeaseMillis: s.ttl.Milliseconds()}, nil
}

func advanceRevision(ctx context.Context, tx *sql.Tx, scope string) error {
	_, err := tx.ExecContext(ctx, `UPDATE chronorank_registry.scopes
		SET revision=nextval('chronorank_registry.revision_seq') WHERE scope=$1`, scope)
	return err
}

func (s *pgStore) retire(ctx context.Context, q *workerv1.RetireRequest) (*emptypb.Empty, error) {
	if !workerv1.ValidIdentity(q.GetScope()) || !workerv1.ValidIdentity(q.GetShardId()) ||
		q.GetInstanceId() != "" && !workerv1.ValidIdentity(q.GetInstanceId()) {
		return nil, status.Error(codes.InvalidArgument, "valid scope and shard_id are required")
	}
	err := s.mutate(ctx, q.Scope, func(tx *sql.Tx) error {
		var active, owned int64
		err := tx.QueryRowContext(ctx, `SELECT COUNT(r.replica_id), COUNT(r.replica_id) FILTER (WHERE r.instance_id=$3)
			FROM chronorank_registry.shards h LEFT JOIN chronorank_registry.replicas r ON
			(h.scope,h.shard_id)=(r.scope,r.shard_id) AND r.expires_at > statement_timestamp()
			WHERE h.scope=$1 AND h.shard_id=$2 GROUP BY h.shard_id`, q.Scope, q.ShardId, q.InstanceId).Scan(&active, &owned)
		if errors.Is(err, sql.ErrNoRows) {
			return nil // Idempotent for retries of a committed retirement.
		}
		if err != nil {
			return err
		}
		if (q.InstanceId == "" && active != 0) || (q.InstanceId != "" && (owned != 1 || active != 1)) {
			return status.Error(codes.FailedPrecondition, "retire requires all leases to expire or the sole live replica owner")
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM chronorank_registry.shards WHERE scope=$1 AND shard_id=$2`, q.Scope, q.ShardId); err != nil {
			return err
		}
		if err := advanceRevision(ctx, tx, q.Scope); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM chronorank_registry.scopes WHERE scope=$1 AND
			NOT EXISTS (SELECT 1 FROM chronorank_registry.shards WHERE scope=$1)`, q.Scope)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// One statement obtains the logical revision, required IDs, and live replicas
// from the same MVCC snapshot and the same lease clock. Empty replica lists
// represent a required unavailable shard, including after every lease expires.
func (s *pgStore) snapshot(ctx context.Context, scope string) (int64, []pgShard, error) {
	_, revision, shards, err := s.route(ctx, scope, time.Time{})
	return revision, shards, err
}

// route samples the active ownership epoch and all replica leases under one
// PostgreSQL statement snapshot. An unassigned scope has epoch zero.
func (s *pgStore) route(ctx context.Context, scope string, expires time.Time) (int64, int64, []pgShard, error) {
	var deadline *time.Time
	if !expires.IsZero() {
		deadline = &expires
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+writablePrimary+`, COALESCE($2::timestamptz > statement_timestamp(), true), COALESCE(own.active_epoch,0), COALESCE(route.revision,0),
		route.shard_id,route.replica_id,route.instance_id,route.address,route.use_tls
		FROM (VALUES (1)) AS probe(val) LEFT JOIN chronorank_ownership.scopes own ON own.scope=$1 LEFT JOIN LATERAL (
			SELECT s.revision,h.shard_id,r.replica_id,r.instance_id,r.address,r.use_tls
			FROM chronorank_registry.scopes s JOIN chronorank_registry.shards h USING(scope)
			LEFT JOIN chronorank_registry.replicas r ON (r.scope,r.shard_id)=(h.scope,h.shard_id)
			AND r.ready AND r.expires_at > statement_timestamp()
            AND (COALESCE(own.active_epoch,0)=0
                 OR EXISTS (SELECT 1 FROM chronorank_ownership.progress p
                            WHERE p.epoch=own.active_epoch AND (p.scope,p.shard_id,p.replica_id,p.instance_id)=(r.scope,r.shard_id,r.replica_id,r.instance_id)))
            WHERE s.scope=$1
		) AS route ON true ORDER BY route.shard_id,route.replica_id`, scope, deadline)
	if err != nil {
		return 0, 0, nil, err
	}
	defer rows.Close()
	var epoch, revision int64
	var shards []pgShard
	for rows.Next() {
		var writable, fresh bool
		var shard, replica, instance, address sql.NullString
		var tls sql.NullBool
		if err := rows.Scan(&writable, &fresh, &epoch, &revision, &shard, &replica, &instance, &address, &tls); err != nil {
			return 0, 0, nil, err
		}
		if !writable {
			return 0, 0, nil, status.Error(codes.Unavailable, "writable registry unavailable")
		}
		if !fresh {
			return 0, 0, nil, readcut.ErrExpired
		}
		if !shard.Valid {
			continue
		}
		if len(shards) == 0 || shards[len(shards)-1].ID != shard.String {
			shards = append(shards, pgShard{ID: shard.String})
		}
		if replica.Valid {
			last := &shards[len(shards)-1]
			last.Replicas = append(last.Replicas, pgReplica{replica.String, instance.String, workerEndpoint{Address: address.String, TLS: tls.Bool}})
		}
	}
	if err := rows.Err(); err != nil {
		return 0, 0, nil, err
	}
	return epoch, revision, shards, nil
}
