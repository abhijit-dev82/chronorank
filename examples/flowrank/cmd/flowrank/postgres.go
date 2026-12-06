package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/lib/pq"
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
	if !fitsArchiveTime(cutoff) {
		return nil, errors.New("cutoff exceeds archive nanosecond range")
	}
	tx, err := a.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	next, err := a.cursors(ctx, tx)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, sampleColumns+`
		FROM flow_samples s JOIN flow_archive_cursors c USING(topic,partition_id)
		WHERE s.topic=$1 AND s.at_ns >= $2 AND s.source_offset < c.next_offset`, a.topic, cutoff.UnixNano())
	if err != nil {
		return nil, err
	}
	if err = scanArchived(rows, apply); err != nil {
		return nil, err
	}
	return next, tx.Commit()
}

const sampleColumns = "SELECT s.partition_id,s.source_offset,s.at_ns,s.tenant,s.flow_key,s.estimated_bytes,s.payload_format,s.payload,s.metadata_json "

const offsetTailRows = sampleColumns + `FROM flow_samples s WHERE s.topic=$1 AND s.partition_id=$2
	AND s.source_offset >= $3 AND s.source_offset < $4 AND s.at_ns >= $5 AND s.at_ns < $6`

// restoreCut replays only observations below each requested exclusive offset.
// The cursor and rows share one MVCC snapshot; a lagging archive fails closed.
func (a postgresArchive) restoreCut(ctx context.Context, m ownership.Manifest, shard string, cut ownership.Cut, start, end time.Time, apply func(sample) error) error {
	return a.restoreAfter(ctx, m, shard, nil, cut, start, end, apply)
}

// restoreAfter includes late arrivals in the offset tail and observations already
// archived below the base offsets whose event time enters the new interval.
// Validate placement on all partitions, including those owned by other shards.
func (a postgresArchive) restoreAfter(ctx context.Context, m ownership.Manifest, shard string, base *replayPosition, cut ownership.Cut, start, end time.Time, apply func(sample) error) error {
	if err := m.Validate(); err != nil {
		return err
	}
	if !fitsArchiveTime(start) || !fitsArchiveTime(end) {
		return errors.New("interval exceeds archive nanosecond range")
	}
	if m.Topic != a.topic || !slices.Contains(m.Owners, shard) || !end.After(start) {
		return errors.New("invalid strict replay topic, owner or interval")
	}
	if err := cut.Validate(m); err != nil {
		return err
	}
	tx, err := a.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	next, err := a.cursors(ctx, tx)
	if err != nil {
		return err
	}
	if err = ownership.Cut(next).Validate(m); err != nil {
		return err
	}
	if !ownership.Cut(next).Covers(cut) {
		return errors.New("archive has not reached the requested source cut")
	}
	limits := make([]int64, len(m.Owners))
	for p, n := range cut {
		limits[p] = n
	}
	consume := func(query string, args ...any) error {
		rows, err := tx.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		return scanArchived(rows, func(s sample) error {
			take, err := m.Admit(a.topic, shard, s.Tenant, s.Flow, s.partition)
			if err != nil || !take {
				return err
			}
			return apply(s)
		})
	}
	if base == nil {
		err = consume(sampleColumns+`FROM flow_samples s WHERE s.topic=$1
			AND s.at_ns >= $2 AND s.at_ns < $3 AND s.source_offset < ($4::bigint[])[s.partition_id+1]`,
			a.topic, start.UnixNano(), end.UnixNano(), pq.Array(limits))
	} else {
		// Feed PostgreSQL explicit partition and offset ranges for PK index scans.
		for p, hi := range limits {
			lo := base.Cut.Offsets[p]
			if lo == hi {
				continue
			}
			err = consume(offsetTailRows,
				a.topic, p, lo, hi, start.UnixNano(), end.UnixNano())
			if err != nil {
				return err
			}
		}
		if end.After(base.Cut.End) {
			oldLimits := make([]int64, len(limits))
			for p := range oldLimits {
				oldLimits[p] = base.Cut.Offsets[p]
			}
			enter := base.Cut.End
			if start.After(enter) {
				enter = start
			}
			err = consume(sampleColumns+`FROM flow_samples s WHERE s.topic=$1 AND s.at_ns >= $2
				AND s.at_ns < $3 AND s.source_offset < ($4::bigint[])[s.partition_id+1]`,
				a.topic, enter.UnixNano(), end.UnixNano(), pq.Array(oldLimits))
		}
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func scanArchived(rows *sql.Rows, apply func(sample) error) error {
	defer rows.Close()
	for rows.Next() {
		var err error
		var partition int
		var offset, ns int64
		var s sample
		var legacy sql.NullInt64
		var format sql.NullString
		var header []byte
		if err := rows.Scan(&partition, &offset, &ns, &s.Tenant, &s.Flow, &legacy, &format, &s.payload, &header); err != nil {
			return err
		}
		s.partition = partition
		s.At = time.Unix(0, ns).UTC()
		if format.Valid {
			s.format = format.String
			if s.format == "json" {
				// Apply today's metadata mapping to archived JSON as well.
				// The archive columns remain authoritative for time and identity.
				var attrs struct {
					Metadata chronorank.Metadata `json:"metadata"`
				}
				err = json.Unmarshal(s.payload, &attrs)
				s.Metadata = attrs.Metadata
			} else {
				s.Metadata, err = chronorank.ParseMetadata(header)
			}
			if err != nil {
				return fmt.Errorf("archive partition %d offset %d: %w", partition, offset, err)
			}
		} else {
			if !legacy.Valid {
				return fmt.Errorf("archive row has neither a metric format nor a legacy byte score")
			}
			s.format = "json"
			s.payload, err = json.Marshal(struct {
				sample
				Bytes int64 `json:"bytes"`
			}{s, legacy.Int64})
			if err != nil {
				return err
			}
		}
		if err := apply(s); err != nil {
			return fmt.Errorf("archive partition %d offset %d: %w", partition, offset, err)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return nil
}

// follow archives one validated record per physical Kafka offset. onReady runs
// after the archive reaches the broker fence captured when streaming starts.
func (a postgresArchive) follow(ctx context.Context, src source, binding *workerOwnership, onReady func() error) error {
	src = binding.source(src)
	next, err := a.initialize(ctx, src)
	if err != nil {
		return err
	}
	return follow(ctx, src, next, func(m message) error {
		m.sample.partition = m.partition
		if _, err := binding.admit(m.sample); err != nil {
			return err
		}
		return a.append(ctx, m)
	}, onReady, nil, nil)
}

// initialize takes a starting cursor snapshot before asking Kafka for its bounds.
// A running archiver can advance during a deployment without making its cursor
// appear ahead of a previously sampled Kafka end. Existing rows are never reset.
func (a postgresArchive) initialize(ctx context.Context, src source) (cursors, error) {
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	next, err := a.cursors(ctx, tx)
	if err != nil {
		return nil, err
	}
	b, err := src.bounds(ctx)
	if err != nil {
		return nil, err
	}
	// New partitions must still be readable from zero. Insert in a common
	// order when another initializer starts at the same time. A concurrent
	// insert or append preserves its durable cursor; append deduplicates
	// any offsets overlapping our captured starting position.
	for _, p := range slices.Sorted(maps.Keys(b)) {
		if _, exists := next[p]; exists {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO flow_archive_cursors(topic,partition_id,next_offset) VALUES($1,$2,0) ON CONFLICT DO NOTHING`, a.topic, p); err != nil {
			return nil, err
		}
		next[p] = 0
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
	var header []byte
	if s.format == "protobuf" {
		header = s.Metadata.Bytes()
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO flow_samples(topic,partition_id,source_offset,at_ns,tenant,flow_key,payload_format,payload,metadata_json) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, a.topic, m.partition, m.offset, s.At.UnixNano(), s.Tenant, s.Flow, s.format, s.payload, header); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE flow_archive_cursors SET next_offset=$3 WHERE topic=$1 AND partition_id=$2`, a.topic, m.partition, next+1); err != nil {
		return err
	}
	return tx.Commit()
}
