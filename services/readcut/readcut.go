// Package readcut records a producer-certified event-time watermark and exact
// Kafka offsets for repeatable distributed ranking reads.
package readcut

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/abhijit-dev82/chronorank/services/ownership"
)

// Publication is immutable. Each offset is exclusive. Start is the earliest
// event time covered by the archive. Watermark is supplied by the event source.
type Publication struct {
	Scope     string        `json:"scope"`
	Epoch     int64         `json:"epoch"`
	Topic     string        `json:"topic"`
	Metric    string        `json:"metric_id"`
	Offsets   ownership.Cut `json:"offsets"`
	Start     time.Time     `json:"start"`
	End       time.Time     `json:"end"`
	Watermark time.Time     `json:"watermark"`
	Expires   time.Time     `json:"expires"`
}

var (
	ErrExpired    = errors.New("publication expired")
	ErrUnknown    = errors.New("unknown publication")
	ErrIncomplete = errors.New("publication does not cover the requested interval")
)

// Validate checks the immutable certificate against its authoritative epoch.
func (p Publication) Validate(m ownership.Manifest) error {
	if err := m.Validate(); err != nil {
		return err
	}
	if p.Scope != m.Scope || p.Epoch != m.Epoch || p.Topic != m.Topic || strings.TrimSpace(p.Metric) == "" {
		return errors.New("publication does not match ownership manifest")
	}
	if err := p.Offsets.Validate(m); err != nil {
		return err
	}
	for _, at := range []time.Time{p.Start, p.End, p.Watermark, p.Expires} {
		if at.IsZero() || at.Year() < 1 || at.Year() > 9999 {
			return errors.New("publication requires four RFC3339 timestamps")
		}
	}
	aligned := p.Start.Equal(p.Start.Truncate(time.Minute)) && p.End.Equal(p.End.Truncate(time.Minute))
	if !aligned || !p.Start.Before(p.End) || !p.End.Before(p.Expires) || p.Expires.Nanosecond() != 0 {
		return errors.New("invalid coverage or expiry (start/end must be minute-aligned; expiry is whole seconds)")
	}
	return nil
}

// Covers verifies the certified event-time bounds for a half-open interval.
func (p Publication) Covers(start, end time.Time) error {
	if start.Before(p.Start) {
		return ErrExpired
	}
	if !start.Before(end) || end.After(p.End) || end.After(p.Watermark) {
		return ErrIncomplete
	}
	return nil
}

func (p Publication) wire() ([]byte, string) {
	p.Start, p.End, p.Watermark, p.Expires = p.Start.UTC(), p.End.UTC(), p.Watermark.UTC(), p.Expires.UTC()
	data, err := json.Marshal(p)
	if err != nil {
		return nil, ""
	}
	sum := sha256.Sum256(data)
	return data, fmt.Sprintf("%d.%x", p.Expires.Unix(), sum)
}

// ID returns the stable content digest with its UTC expiry, or empty for an unencodable certificate.
func (p Publication) ID() string { _, id := p.wire(); return id }

// Expiry is embedded in the token so removal of expired rows doesn't turn a
// previously valid revision into an apparent empty board.
func Expiry(id string) (time.Time, error) {
	a, b, ok := strings.Cut(id, ".")
	if !ok || len(b) != 64 {
		return time.Time{}, ErrUnknown
	}
	if _, err := hex.DecodeString(b); err != nil {
		return time.Time{}, ErrUnknown
	}
	sec, err := strconv.ParseInt(a, 10, 64)
	if err != nil {
		return time.Time{}, ErrUnknown
	}
	return time.Unix(sec, 0).UTC(), nil
}

// Schema is applied under the shared registry migration lock.
const Schema = `CREATE TABLE IF NOT EXISTS chronorank_ownership.publications (
 scope text NOT NULL, id text NOT NULL, publication jsonb NOT NULL,
 expires_at timestamptz NOT NULL, PRIMARY KEY(scope,id)) ;
 CREATE INDEX IF NOT EXISTS publications_expiry ON chronorank_ownership.publications(expires_at);
 CREATE SEQUENCE IF NOT EXISTS chronorank_ownership.publication_seq;
 ALTER TABLE chronorank_ownership.publications ADD COLUMN IF NOT EXISTS published_seq bigint;
 ALTER TABLE chronorank_ownership.publications ALTER COLUMN published_seq SET DEFAULT nextval('chronorank_ownership.publication_seq');
 CREATE INDEX IF NOT EXISTS publications_by_scope_seq ON chronorank_ownership.publications(scope, published_seq DESC)`

// Publish registers a certificate from a trusted producer. Activation and
// publication are ordered by the ownership scope lock. Replay is idempotent.
func Publish(ctx context.Context, db *sql.DB, p Publication) (string, error) {
	m, err := ownership.Active(ctx, db, p.Scope)
	if err != nil {
		return "", err
	}
	if err = p.Validate(m); err != nil {
		return "", err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var current int64
	var barrier []byte
	if err = tx.QueryRowContext(ctx, "SELECT active_epoch,cut FROM chronorank_ownership.scopes WHERE scope=$1 FOR UPDATE", p.Scope).Scan(&current, &barrier); err != nil {
		return "", err
	}
	var activation ownership.Cut
	if err = json.Unmarshal(barrier, &activation); err != nil {
		return "", err
	}
	if !p.Offsets.Covers(activation) {
		return "", errors.New("publication precedes the epoch activation barrier")
	}
	if current != p.Epoch {
		return "", errors.New("ownership epoch changed")
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM chronorank_ownership.publications WHERE expires_at <= statement_timestamp()"); err != nil {
		return "", err
	}
	data, id := p.wire()
	var fresh bool
	if err = tx.QueryRowContext(ctx, "SELECT $1::timestamptz > statement_timestamp()", p.Expires).Scan(&fresh); err != nil {
		return "", err
	}
	if !fresh {
		return "", ErrExpired
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO chronorank_ownership.publications(scope,id,publication,expires_at) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING", p.Scope, id, string(data), p.Expires)
	if err != nil {
		return "", err
	}
	if err := ownership.RecordCut(ctx, tx, m, p.Offsets); err != nil {
		return "", err
	}
	return id, tx.Commit()
}

// Load reads an unexpired certificate and verifies its scope and digest.
func Load(ctx context.Context, db *sql.DB, scope, id string) (Publication, error) {
	var p Publication
	var data []byte
	err := db.QueryRowContext(ctx, "SELECT publication FROM chronorank_ownership.publications WHERE scope=$1 AND id=$2 AND expires_at>statement_timestamp()", scope, id).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		when, e := Expiry(id)
		if e == nil && !time.Now().Before(when) {
			return p, ErrExpired
		}
		return p, ErrUnknown
	}
	if err != nil {
		return p, err
	}
	if err = json.Unmarshal(data, &p); err != nil {
		return p, err
	}
	if p.Scope != scope || p.ID() != id {
		return p, errors.New("publication digest mismatch")
	}
	return p, nil
}
