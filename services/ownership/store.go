package ownership

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/lib/pq"
)

//go:embed schema.sql
var schema string

// Init installs the ownership schema on the registry primary, serializing
// concurrent gateway/admin startups.
func Init(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(617491880017::bigint)"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, schema); err != nil {
		return err
	}
	return tx.Commit()
}

type querier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func load(ctx context.Context, q querier, query string, args ...any) (Manifest, error) {
	var m Manifest
	err := q.QueryRowContext(ctx, query, args...).Scan(&m.Scope, &m.Epoch, &m.Topic, pq.Array(&m.Owners))
	if err != nil {
		return Manifest{}, err
	}
	return m, m.Validate()
}

const selectManifest = "SELECT e.scope,e.epoch,e.topic,e.owners FROM chronorank_ownership.epochs e "

// Active resolves the current authoritative manifest. An unmanaged or staged-only
// scope returns sql.ErrNoRows. Connect to the registry's writable primary.
func Active(ctx context.Context, db *sql.DB, scope string) (Manifest, error) {
	return load(ctx, db, selectManifest+`JOIN chronorank_ownership.scopes s ON (s.scope,s.active_epoch)=(e.scope,e.epoch) WHERE e.scope=$1`, scope)
}

// At loads a staged, active, or historical immutable manifest.
func At(ctx context.Context, db *sql.DB, scope string, epoch int64) (Manifest, error) {
	return load(ctx, db, selectManifest+"WHERE e.scope=$1 AND e.epoch=$2", scope, epoch)
}

// lockScope shares the per-scope lock used by registry membership and heartbeats.
func lockScope(ctx context.Context, tx *sql.Tx, scope string) error {
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(1129468498,hashtext($1))", scope)
	return err
}

// Stage persists an immutable manifest. Topic and partition count stay fixed
// across epochs so replacement workers can replay the same retained input.
func Stage(ctx context.Context, db *sql.DB, m Manifest) error {
	return StageIfActive(ctx, db, m, nil)
}

// StageIfActive also checks the active epoch under the scope's cutover lock.
// A release can list every epoch it will keep serving to detect a premature
// promotion or rollback. An unactivated scope is always eligible. A nil list
// skips this check, preserving the ordinary Stage behavior.
func StageIfActive(ctx context.Context, db *sql.DB, m Manifest, allowed []int64) error {
	if err := m.Validate(); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = lockScope(ctx, tx, m.Scope); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO chronorank_ownership.scopes(scope) VALUES($1) ON CONFLICT DO NOTHING", m.Scope); err != nil {
		return err
	}
	if allowed != nil {
		var active int64
		if err := tx.QueryRowContext(ctx, "SELECT active_epoch FROM chronorank_ownership.scopes WHERE scope=$1", m.Scope).Scan(&active); err != nil {
			return err
		}
		if active != 0 && !slices.Contains(allowed, active) {
			return fmt.Errorf("scope %q is serving epoch %d, outside the retained epochs %v", m.Scope, active, allowed)
		}
	}
	// Prefer the requested immutable row, even if a newer epoch was staged.
	// For a new epoch the latest row is the reference for source continuity.
	last, err := load(ctx, tx, selectManifest+"WHERE e.scope=$1 ORDER BY (e.epoch=$2) DESC, e.epoch DESC LIMIT 1", m.Scope, m.Epoch)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return err
	case m.Equal(last):
		return tx.Commit()
	case m.Epoch <= last.Epoch || m.Topic != last.Topic || len(m.Owners) != len(last.Owners):
		return errors.New("staging requires a higher epoch and stable source topic and partition count")
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO chronorank_ownership.epochs(scope,epoch,topic,owners) VALUES($1,$2,$3,$4)", m.Scope, m.Epoch, m.Topic, pq.Array(m.Owners)); err != nil {
		return err
	}
	return tx.Commit()
}

// Report persists a process's successfully published contiguous source position.
// Its readiness for cutover also requires an unexpired shared-registry lease.
func Report(ctx context.Context, db *sql.DB, m Manifest, shard, replica, instance string, cut Cut) error {
	if !slices.Contains(m.Owners, shard) || !workerv1.ValidIdentity(replica) || !workerv1.ValidIdentity(instance) {
		return errors.New("invalid progress reporter")
	}
	if err := cut.Validate(m); err != nil {
		return err
	}
	data, err := json.Marshal(cut)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `INSERT INTO chronorank_ownership.progress(scope,epoch,shard_id,replica_id,instance_id,offsets)
	VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(scope,epoch,shard_id,replica_id,instance_id) DO UPDATE SET offsets=excluded.offsets`, m.Scope, m.Epoch, shard, replica, instance, string(data))
	return err
}

// RecordCut retains the greatest certified offset in each partition, including
// after a token expires. Call it in the publication transaction with the scope
// row locked. A new epoch must at least catch up to every advertised position.
func RecordCut(ctx context.Context, tx *sql.Tx, m Manifest, cut Cut) error {
	if err := cut.Validate(m); err != nil {
		return err
	}
	data, err := json.Marshal(cut)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE chronorank_ownership.scopes AS s
		SET certified_offsets=(SELECT jsonb_object_agg(n.key, greatest(n.value::bigint,(s.certified_offsets->>n.key)::bigint))
			FROM jsonb_each_text($3::jsonb) n)
		WHERE scope=$1 AND active_epoch=$2`, m.Scope, m.Epoch, string(data))
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return errors.New("cannot certify a cut for an inactive epoch")
	}
	return err
}

// Activate atomically changes the active mapping if expected still owns the
// scope and each replacement shard has a ready process covering the common
// barrier. Roll back by staging the previous map with a fresh epoch.
func Activate(ctx context.Context, db *sql.DB, scope string, expected, candidate int64, barrier Cut) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = lockScope(ctx, tx, scope); err != nil {
		return err
	}
	var current int64
	var data, certified []byte
	if err = tx.QueryRowContext(ctx, "SELECT active_epoch,cut,certified_offsets FROM chronorank_ownership.scopes WHERE scope=$1 FOR UPDATE", scope).Scan(&current, &data, &certified); err != nil {
		return err
	}
	if current != expected || candidate <= current {
		return errors.New("ownership epoch changed or candidate is stale")
	}
	m, err := load(ctx, tx, selectManifest+"WHERE e.scope=$1 AND e.epoch=$2", scope, candidate)
	if err != nil {
		return err
	}
	if err = barrier.Validate(m); err != nil {
		return err
	}
	for _, prior := range [][]byte{data, certified} {
		var oldCut Cut
		if err = json.Unmarshal(prior, &oldCut); err != nil {
			return err
		}
		if !barrier.Covers(oldCut) {
			return errors.New("cutover barrier regresses behind an active or already certified position")
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT p.shard_id,p.offsets FROM chronorank_ownership.progress p
	JOIN chronorank_registry.replicas r USING(scope,shard_id,replica_id,instance_id)
	WHERE p.scope=$1 AND p.epoch=$2 AND r.ready AND r.expires_at>clock_timestamp()`, scope, candidate)
	if err != nil {
		return err
	}
	defer rows.Close()
	ready := map[string]bool{}
	for rows.Next() {
		var id string
		var progress []byte
		if err = rows.Scan(&id, &progress); err != nil {
			return err
		}
		var cut Cut
		if err = json.Unmarshal(progress, &cut); err != nil {
			return err
		}
		if cut.Validate(m) == nil && cut.Covers(barrier) {
			ready[id] = true
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, id := range m.Owners {
		if !ready[id] {
			return fmt.Errorf("replacement shard %q has no live replica at the barrier", id)
		}
	}
	data, err = json.Marshal(barrier)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE chronorank_ownership.scopes SET active_epoch=$2,cut=$3 WHERE scope=$1", scope, candidate, string(data)); err != nil {
		return err
	}
	return tx.Commit()
}
