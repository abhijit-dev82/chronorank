package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
)

const maxAnchorBytes = 32 << 20

// The position is included inside the library checkpoint checksum. A digest
// of every worker setting that affects stored scores isolates incompatible pods.
type replayPosition struct {
	Layout string
	Cut    readcut.Publication
}
type replayAnchor struct {
	pos  replayPosition
	rank *chronorank.MinuteRanker[int64]
	// lastAttempt bounds serialization work even when storage is read-only or the blob is too large.
	lastAttempt *replayPosition
}

func (s *strictArchive) layoutID() string {
	b, _ := json.Marshal(struct {
		Format            string
		Manifest          ownership.Manifest
		Shard, Projection string
		Retention         time.Duration
		Periods           []time.Duration
		MaxK              int
	}{"ms-v1", s.manifest, s.shard, s.projection.id, s.retention, s.periods, rankapi.MaxK})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func (s *strictArchive) start(c readcut.Publication) time.Time {
	t := c.End.Add(-s.retention)
	if c.Start.After(t) {
		return c.Start
	}
	return t
}

func (s *strictArchive) compatible(p replayPosition, c readcut.Publication) bool {
	b := p.Cut
	if p.Layout != s.layout || b.Validate(s.manifest) != nil || b.Metric != c.Metric ||
		b.End.After(c.End) || !c.Offsets.Covers(b.Offsets) {
		return false
	}
	// After expiration, the base must cover exactly the history retained by
	// this cut. In particular, never widen a previous producer coverage floor.
	remaining := s.start(b)
	if floor := c.End.Add(-s.retention); floor.After(remaining) {
		remaining = floor
	}
	return remaining.Equal(s.start(c))
}

// Inspect at most two small positions before fetching a single bounded blob
// at a time. If another replica replaces an anchor between selects, try the
// next candidate. Any eviction, invalid data or SQL error permits full replay.
func (s *strictArchive) loadAnchor(ctx context.Context, c readcut.Publication) (*replayAnchor, int) {
	db := s.archive.db
	rows, err := db.QueryContext(ctx, `SELECT revision,position FROM flow_rank_checkpoints
		WHERE layout=$1 AND end_ns <= $2 AND expires_at > now() ORDER BY end_ns DESC,created_at DESC LIMIT 2`, s.layout, c.End.UnixNano())
	if err != nil {
		return nil, 0
	}
	type candidate struct {
		revision string
		pos      []byte
	}
	var choices []candidate
	for rows.Next() {
		var candidate candidate
		if err = rows.Scan(&candidate.revision, &candidate.pos); err != nil {
			break
		}
		choices = append(choices, candidate)
	}
	if rows.Close() != nil || err != nil || rows.Err() != nil {
		return nil, 0
	}
	var bytesRead int
	for _, choice := range choices {
		var pos replayPosition
		if json.Unmarshal(choice.pos, &pos) != nil || pos.Cut.ID() != choice.revision || !s.compatible(pos, c) {
			continue
		}
		var payload []byte
		err = db.QueryRowContext(ctx, `SELECT payload FROM flow_rank_checkpoints
			WHERE layout=$1 AND revision=$2 AND octet_length(payload) <= $3`, s.layout, choice.revision, maxAnchorBytes).Scan(&payload)
		if err != nil {
			continue
		}
		bytesRead += len(payload)
		if ctx.Err() != nil {
			return nil, bytesRead
		}
		rank, inner, err := chronorank.RestoreMinuteRanker[int64](bytes.NewReader(payload))
		if ctx.Err() != nil {
			return nil, bytesRead
		}
		if err != nil || !bytes.Equal(inner, choice.pos) || !rank.View().AsOf().Equal(pos.Cut.End) {
			continue
		}
		if wm, ok := rank.View().Watermark(); !ok || !wm.Equal(pos.Cut.Watermark) {
			continue
		}
		return &replayAnchor{pos: pos, rank: rank, lastAttempt: &pos}, bytesRead
	}
	return nil, bytesRead
}

type boundedBuffer struct {
	bytes.Buffer
	ctx context.Context
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) > maxAnchorBytes-b.Len() {
		return 0, errors.New("checkpoint exceeds shared archive limit")
	}
	return b.Buffer.Write(p)
}

func shouldSaveAnchor(base *replayPosition, c readcut.Publication) bool {
	if base == nil || c.End.Sub(base.Cut.End) >= 5*time.Minute || !time.Now().Before(base.Cut.Expires) {
		return true
	}
	remaining := int64(4096)
	for p, hi := range c.Offsets {
		delta := hi - base.Cut.Offsets[p]
		if delta >= remaining {
			return true
		}
		remaining -= delta
	}
	return false
}

func (s *strictArchive) saveAnchor(ctx context.Context, a *replayAnchor) error {
	pos, err := json.Marshal(a.pos)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	buf := boundedBuffer{ctx: ctx}
	if _, err = a.rank.Checkpoint(pos).WriteTo(&buf); err != nil {
		return err
	}
	tx, err := s.archive.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Serialize two replicas writing the same layout and pruning its history.
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, s.layout); err != nil {
		return err
	}
	c := a.pos.Cut
	if _, err = tx.ExecContext(ctx, `DELETE FROM flow_rank_checkpoints WHERE expires_at <= now()`); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO flow_rank_checkpoints(layout,revision,end_ns,expires_at,position,payload)
		VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(layout,revision) DO UPDATE SET position=excluded.position,payload=excluded.payload`,
		s.layout, c.ID(), c.End.UnixNano(), c.Expires, pos, buf.Bytes()); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM flow_rank_checkpoints WHERE layout=$1 AND revision IN
		(SELECT revision FROM flow_rank_checkpoints WHERE layout=$1 ORDER BY end_ns DESC,created_at DESC OFFSET 2)`, s.layout); err != nil {
		return err
	}
	return tx.Commit()
}
