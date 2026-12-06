package query

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/abhijit-dev82/chronorank/services/readcut"
	"github.com/lib/pq"
)

func initializeHandleSigner(ctx context.Context, tx *sql.Tx) ([]byte, error) {
	// The registry migration lock serializes first startup across pods.
	key := make([]byte, 32)
	rand.Read(key)
	if _, err := tx.ExecContext(ctx, `INSERT INTO chronorank_registry.handle_signer(singleton,secret)
		VALUES(true,$1) ON CONFLICT DO NOTHING`, key); err != nil {
		return nil, err
	}
	err := tx.QueryRowContext(ctx, "SELECT secret FROM chronorank_registry.handle_signer WHERE singleton").Scan(&key)
	return key, err
}

func (s *pgStore) signingKey() []byte { return s.handleKey }

// Resolve the complete vector in one statement on the writable registry. New
// certificates are ordered under the per-scope publisher lock. Older databases
// had no publication sequence, so historical cuts use total offset progress.
func (s *pgStore) resolveMembers(ctx context.Context, scopes []string, start, end time.Time) ([]memberOutcome, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT q.scope, `+writablePrimary+`, statement_timestamp(),
		coalesce(o.active_epoch,0),coalesce(r.revision,0),c.id,c.publication,
		e.epoch IS NOT NULL AND NOT EXISTS (
			SELECT 1 FROM unnest(e.owners) required(owner) WHERE NOT EXISTS (
				SELECT 1 FROM chronorank_registry.replicas l JOIN chronorank_ownership.progress p
				USING(scope,shard_id,replica_id,instance_id)
				WHERE l.scope=q.scope AND l.shard_id=required.owner AND p.epoch=o.active_epoch
				AND l.ready AND l.expires_at>statement_timestamp()))
		FROM unnest($1::text[]) WITH ORDINALITY q(scope,ord)
		LEFT JOIN chronorank_ownership.scopes o ON o.scope=q.scope
		LEFT JOIN chronorank_registry.scopes r ON r.scope=q.scope
		LEFT JOIN chronorank_ownership.epochs e ON e.scope=q.scope AND e.epoch=o.active_epoch
		LEFT JOIN LATERAL (
			SELECT id,publication FROM chronorank_ownership.publications
			WHERE scope=q.scope AND (publication->>'epoch')::bigint=o.active_epoch
			ORDER BY (expires_at>statement_timestamp()
				AND (publication->>'start')::timestamptz <= $2 AND (publication->>'end')::timestamptz >= $3
				AND (publication->>'watermark')::timestamptz >= $3) DESC,
				(expires_at>statement_timestamp()) DESC, published_seq DESC NULLS LAST,
				CASE WHEN published_seq IS NULL THEN (SELECT sum(value::numeric)
					FROM jsonb_each_text(publication->'offsets')) END DESC, id DESC LIMIT 1
		) c ON true ORDER BY q.ord`, pq.Array(scopes), start, end)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]memberOutcome, 0, len(scopes))
	for rows.Next() {
		var m memberOutcome
		var writable, ready bool
		var now time.Time
		var id sql.NullString
		var data []byte
		if err := rows.Scan(&m.Scope, &writable, &now, &m.Epoch, &m.Membership, &id, &data, &ready); err != nil {
			return nil, err
		}
		if !writable {
			return nil, scopeUnready
		}
		m.Status = "unavailable"
		if id.Valid {
			var p readcut.Publication
			if err := json.Unmarshal(data, &p); err != nil || p.ID() != id.String || p.Scope != m.Scope || p.Epoch != m.Epoch {
				return nil, errors.New("invalid stored publication")
			}
			m.Revision = id.String
			m.Coverage = &coverage{p.Metric, p.Start, p.End, p.Watermark, p.Expires}
			switch {
			case !now.Before(p.Expires) || start.Before(p.Start):
				m.Status = "expired"
			case !ready:
				m.Status = "unavailable"
			case p.Covers(start, end) != nil:
				m.Status = "behind"
			default:
				m.Status = "covered"
			}
		} else if ready && m.Epoch > 0 && m.Membership > 0 {
			m.Status = "behind"
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// Sample every epoch, durable membership generation and the primary clock
// together, after the last worker response, including for a cross-pod retry.
func (s *pgStore) fenceMembers(ctx context.Context, pins []memberPin) ([]string, error) {
	names := make([]string, len(pins))
	for i, p := range pins {
		names[i] = p.Scope
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+writablePrimary+`, statement_timestamp(),
		coalesce(o.active_epoch,0), coalesce(r.revision,0)
		FROM unnest($1::text[]) WITH ORDINALITY q(scope,ord)
		LEFT JOIN chronorank_ownership.scopes o ON o.scope=q.scope
		LEFT JOIN chronorank_registry.scopes r ON r.scope=q.scope ORDER BY q.ord`, pq.Array(names))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := make([]string, 0, len(pins))
	for rows.Next() {
		var writable bool
		var epoch, membership int64
		var now time.Time
		if err := rows.Scan(&writable, &now, &epoch, &membership); err != nil {
			return nil, err
		}
		p := pins[len(states)]
		exp, _ := readcut.Expiry(p.Revision)
		state := "covered"
		switch {
		case !writable:
			return nil, scopeUnready
		case !now.Before(exp):
			state = "expired"
		case epoch != p.Epoch || membership != p.Membership:
			state = "unavailable"
		}
		states = append(states, state)
	}
	return states, rows.Err()
}
