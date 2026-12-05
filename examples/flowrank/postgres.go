package main

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

type postgresArchive struct {
	db    *sql.DB
	topic string
}

func (a postgresArchive) cursors(ctx context.Context, tx *sql.Tx) (cursors, error) {
	rows, err := tx.QueryContext(ctx, "SELECT partition_id,next_offset FROM flow_archive_cursors WHERE topic=$1", a.topic)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	next := cursors{}
	for rows.Next() {
		var p int
		var n int64
		if err := rows.Scan(&p, &n); err != nil {
			return nil, err
		}
		next[p] = n
	}
	return next, rows.Err()
}

func (a postgresArchive) restore(ctx context.Context, cutoff time.Time, apply func(sample) error) (cursors, error) {
	tx, err := a.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	next, err := a.cursors(ctx, tx)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT s.at_ns,s.tenant,s.flow_key,s.estimated_bytes
		FROM flow_samples s JOIN flow_archive_cursors c USING(topic,partition_id)
		WHERE s.topic=$1 AND s.at_ns >= $2 AND s.source_offset < c.next_offset`, a.topic, cutoff.UnixNano())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var ns int64
		var s sample
		if err := rows.Scan(&ns, &s.Tenant, &s.Flow, &s.Bytes); err != nil {
			return nil, err
		}
		s.At = time.Unix(0, ns).UTC()
		if err := apply(s); err != nil {
			return nil, err
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return next, tx.Commit()
}

func (a postgresArchive) initialize(ctx context.Context, b bounds) (cursors, error) {
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	for p := range b {
		if _, err := tx.ExecContext(ctx, `INSERT INTO flow_archive_cursors(topic,partition_id,next_offset) VALUES($1,$2,0) ON CONFLICT DO NOTHING`, a.topic, p); err != nil {
			return nil, err
		}
	}
	next, err := a.cursors(ctx, tx)
	if err != nil {
		return nil, err
	}
	if err := b.check(next); err != nil {
		return nil, err
	}
	return next, tx.Commit()
}

func (a postgresArchive) append(ctx context.Context, m message) error {
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var next int64
	if err := tx.QueryRowContext(ctx, `SELECT next_offset FROM flow_archive_cursors WHERE topic=$1 AND partition_id=$2 FOR UPDATE`, a.topic, m.partition).Scan(&next); err != nil {
		return err
	}
	if m.offset < next {
		return nil
	}
	if m.offset != next {
		return fmt.Errorf("archive gap in partition %d: next %d received %d", m.partition, next, m.offset)
	}
	s := m.sample
	if err := s.validate(); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO flow_samples(topic,partition_id,source_offset,at_ns,tenant,flow_key,estimated_bytes) VALUES($1,$2,$3,$4,$5,$6,$7)`, a.topic, m.partition, m.offset, s.At.UnixNano(), s.Tenant, s.Flow, s.Bytes); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE flow_archive_cursors SET next_offset=$3 WHERE topic=$1 AND partition_id=$2`, a.topic, m.partition, next+1); err != nil {
		return err
	}
	return tx.Commit()
}
