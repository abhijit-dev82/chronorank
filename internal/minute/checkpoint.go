// Aggregate checkpoints persist the published cut and unpublished absolute
// replacements separately, so recovery does not accidentally expose late or
// open-minute writes before the caller's next Publish.
package minute

import (
	"bytes"
	"crypto/sha256"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"reflect"
	"slices"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

const checkpointMagic = "CRMIN"
const minuteCheckpointVersion byte = 1
const millisecondCheckpointVersion byte = 2

var (
	ErrCheckpoint        = errors.New("chronorank: invalid minute checkpoint")
	ErrCheckpointVersion = errors.New("chronorank: unsupported minute checkpoint version")
)

type checkpointHeader struct {
	Config           Config
	FloatingPoint    bool
	Position         []byte
	Started, Changed bool
	Head             int64
	End, Watermark   time.Time
	Revision         uint64
	Published, Live  []int64
}

// Checkpoint contains a serialization-ready cut. Published data is shared
// immutably. Pending edits are copied with the writer paused; no storage I/O
// or leaderboard building occurs under either lock.
type Checkpoint[T score.Score] struct {
	header    checkpointHeader
	published map[int64]*bucketData[T]
	patches   map[int64]*bucketData[T]
}

func (r *Store[T, S]) Checkpoint(position []byte) Checkpoint[T] {
	r.publishMu.Lock()
	defer r.publishMu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	g := r.current.Load()
	cfg := Config{Retention: time.Duration(r.retention) * time.Minute, MaxK: r.maxK, Mode: r.mode, CollectStats: r.stats != nil, MillisecondPrecision: r.milliseconds}
	for _, w := range r.windows {
		cfg.Windows = append(cfg.Windows, w.width)
	}
	var z T
	h := checkpointHeader{Config: cfg, FloatingPoint: reflect.TypeOf(z).Kind() == reflect.Float64, Position: slices.Clone(position), Started: r.started, Changed: r.changed, Head: r.head, End: g.end, Watermark: g.watermark, Revision: g.revision, Published: g.minutes, Live: make([]int64, 0, len(r.buckets))}
	cp := Checkpoint[T]{header: h, published: g.buckets, patches: make(map[int64]*bucketData[T])}
	for minute, b := range r.buckets {
		cp.header.Live = append(cp.header.Live, minute)
		if b.pending != nil {
			part := &bucketData[T]{scores: cloneGroups(b.pending.scores), labels: cloneGroups(b.pending.labels), samples: cloneGroups(b.pending.samples)}
			// Writes append to existing slices. Cloned map entries pin the
			// captured lengths; their prefixes are immutable from here on.
			cp.patches[minute] = part
		}
	}
	return cp
}

func cloneGroups[M ~map[string]map[string]V, V any](m M) M {
	out := maps.Clone(m)
	for k, v := range out {
		out[k] = maps.Clone(v)
	}
	return out
}

type checkpointBucket[T score.Score] struct {
	Scores     bucket[T]
	Attributes map[string]map[string][]byte
	Samples    samples[T]
}

func (b *bucketData[T]) encode(enc *gob.Encoder) error {
	var row checkpointBucket[T]
	if b != nil {
		row.Scores = b.scores
		row.Samples = b.samples
		if len(b.labels) > 0 {
			row.Attributes = make(map[string]map[string][]byte, len(b.labels))
		}
		for group, attrs := range b.labels {
			data := make(map[string][]byte, len(attrs))
			for key, obj := range attrs {
				data[key] = obj.Bytes()
			}
			row.Attributes[group] = data
		}
	}
	return enc.Encode(row)
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	w.n += int64(n)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return n, err
}

func (c Checkpoint[T]) WriteTo(w io.Writer) (int64, error) {
	if c.header.Config.Retention == 0 {
		return 0, ErrCheckpoint
	}
	dest := &countingWriter{w: w}
	sum := sha256.New()
	body := io.MultiWriter(dest, sum)
	version := minuteCheckpointVersion
	if c.header.Config.MillisecondPrecision {
		version = millisecondCheckpointVersion // older readers must reject this cut
	}
	if _, err := io.WriteString(body, checkpointMagic+string([]byte{version})); err != nil {
		return dest.n, err
	}
	enc := gob.NewEncoder(body)
	if err := enc.Encode(c.header); err != nil {
		return dest.n, err
	}
	for _, minute := range c.header.Published {
		if err := c.published[minute].encode(enc); err != nil {
			return dest.n, err
		}
	}
	for _, minute := range c.header.Live {
		if err := c.patches[minute].encode(enc); err != nil {
			return dest.n, err
		}
	}
	_, err := dest.Write(sum.Sum(nil))
	return dest.n, err
}

func checkpointInvalid(err error) error { return fmt.Errorf("%w: %v", ErrCheckpoint, err) }

// Restore populates a newly allocated store. The public facade only returns
// the new instance after all integrity, layout, and metadata checks succeed.
func (r *Store[T, S]) Restore(src io.Reader, rank func(map[string]T, int, func(string) metadata.Object) S) ([]byte, error) {
	data, err := io.ReadAll(src)
	if err != nil {
		return nil, err
	}
	const offset = len(checkpointMagic) + 1
	if len(data) < offset || string(data[:offset-1]) != checkpointMagic {
		return nil, ErrCheckpoint
	}
	version := data[offset-1]
	if version != minuteCheckpointVersion && version != millisecondCheckpointVersion {
		return nil, ErrCheckpointVersion
	}
	if len(data) < offset+sha256.Size {
		return nil, ErrCheckpoint
	}
	n := len(data) - sha256.Size
	check := sha256.Sum256(data[:n])
	if !bytes.Equal(check[:], data[n:]) {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrCheckpoint)
	}
	wire := bytes.NewReader(data[offset:n])
	dec := gob.NewDecoder(wire)
	var h checkpointHeader
	if err := dec.Decode(&h); err != nil {
		return nil, checkpointInvalid(err)
	}
	if h.Config.MillisecondPrecision != (version == millisecondCheckpointVersion) {
		return nil, ErrCheckpoint
	}
	var z T
	if h.FloatingPoint != (reflect.TypeOf(z).Kind() == reflect.Float64) {
		return nil, fmt.Errorf("%w: numeric type mismatch", ErrCheckpoint)
	}
	if err := r.Init(h.Config, rank); err != nil {
		return nil, checkpointInvalid(err)
	}
	if err := h.validate(r.retention); err != nil {
		return nil, err
	}
	intern := make(map[string]metadata.Object)
	for _, m := range h.Published {
		b, err := decodeBucket[T](dec, intern, r.milliseconds, r.mode, nil)
		if err != nil {
			return nil, err
		}
		if b == nil {
			return nil, ErrCheckpoint
		}
		r.buckets[m] = &writerBucket[T]{pending: b}
	}
	if h.Revision != 0 {
		if err := r.PublishWithWatermark(h.End, h.Watermark); err != nil {
			return nil, checkpointInvalid(err)
		}
		r.current.Load().revision = h.Revision
	}
	g := r.current.Load()
	r.buckets = make(map[int64]*writerBucket[T], len(h.Live))
	for _, m := range h.Live {
		base := g.buckets[m]
		patch, err := decodeBucket[T](dec, intern, r.milliseconds, r.mode, base)
		if err != nil {
			return nil, err
		}
		if (base == nil && patch == nil) || (patch != nil && h.Revision != 0 && m < eventMinute(h.End) && !h.Changed) {
			return nil, ErrCheckpoint
		}
		r.buckets[m] = &writerBucket[T]{base: base, pending: patch}
	}
	for _, m := range h.Published {
		if m >= h.Head-r.retention && r.buckets[m] == nil {
			return nil, ErrCheckpoint
		}
	}
	if wire.Len() != 0 {
		return nil, fmt.Errorf("%w: trailing data", ErrCheckpoint)
	}
	if err := r.restoreAttributes(); err != nil {
		return nil, err
	}
	r.started, r.head, r.changed = h.Started, h.Head, h.Changed
	r.seedRestoredStats()
	return h.Position, nil
}

func (h checkpointHeader) validate(retention int64) error {
	if h.Config.MaxK < 1 || h.Config.Retention <= 0 || len(h.Config.Windows) == 0 || h.Head < math.MinInt64/60-1 || h.Head > math.MaxInt64/60 {
		return ErrCheckpoint
	}
	if !h.Started && (h.Head != 0 || h.Changed || h.Revision != 0 || len(h.Live) > 0) {
		return ErrCheckpoint
	}
	if h.Revision == 0 && (!h.End.IsZero() || !h.Watermark.IsZero() || len(h.Published) != 0) {
		return ErrCheckpoint
	}
	end := eventMinute(h.End)
	if h.Revision != 0 && (end > h.Head || (end < h.Head && !h.Changed) || h.End.Unix()%60 != 0 || h.End.Nanosecond() != 0) {
		return ErrCheckpoint
	}
	if !slices.IsSorted(h.Published) || !uniqueMinutes(h.Published, end-retention, end-1) || !uniqueMinutes(h.Live, h.Head-retention, h.Head) {
		return ErrCheckpoint
	}
	return nil
}

func uniqueMinutes(values []int64, oldest, newest int64) bool {
	seen := make(map[int64]bool, len(values))
	for _, v := range values {
		if seen[v] || v < oldest || v > newest {
			return false
		}
		seen[v] = true
	}
	return true
}

func decodeBucket[T score.Score](dec *gob.Decoder, intern map[string]metadata.Object, fine bool, mode score.Mode, base *bucketData[T]) (*bucketData[T], error) {
	var row checkpointBucket[T]
	if err := dec.Decode(&row); err != nil {
		return nil, checkpointInvalid(err)
	}
	if len(row.Scores) == 0 && len(row.Attributes) == 0 && len(row.Samples) == 0 {
		return nil, nil
	}
	b := &bucketData[T]{scores: row.Scores, samples: row.Samples}
	if err := b.validateScores(base, fine, mode); err != nil {
		return nil, err
	}
	if len(row.Attributes) > 0 {
		b.labels = make(labels)
	}
	for group, attrs := range row.Attributes {
		labels := make(map[string]metadata.Object, len(attrs))
		for k, raw := range attrs {
			if _, ok := b.lookup(group, k); !ok || len(raw) == 0 {
				return nil, ErrCheckpoint
			}
			if obj, ok := intern[string(raw)]; ok {
				labels[k] = obj
				continue
			}
			obj, err := metadata.Parse(raw)
			if err != nil {
				return nil, checkpointInvalid(err)
			}
			intern[string(raw)] = obj
			labels[k] = obj
		}
		b.labels[group] = labels
	}
	return b, nil
}

// Check both representations of a score before exposing a restored view.
// A pending fine-index patch may refer to an unchanged published aggregate.
func (b *bucketData[T]) validateScores(base *bucketData[T], fine bool, mode score.Mode) error {
	for group, scores := range b.scores {
		if len(scores) == 0 {
			return ErrCheckpoint
		}
		if fine {
			for key := range scores {
				if len(b.samples[group][key]) == 0 {
					return ErrCheckpoint
				}
			}
		}
	}
	for group, keys := range b.samples {
		if !fine || len(keys) == 0 {
			return ErrCheckpoint
		}
		for key, rows := range keys {
			prior, found := base.lookup(group, key)
			want, updated := b.lookup(group, key)
			if !updated {
				want = prior // e.g. a MAX patch that did not change the minute
			}
			if (!updated && !found) || len(rows) == 0 {
				return ErrCheckpoint
			}
			for _, row := range rows {
				if row.Offset >= millisecondsPerMinute || math.IsNaN(float64(row.Value)) || math.IsInf(float64(row.Value), 0) {
					return ErrCheckpoint
				}
				if mode == score.Sum {
					prior += row.Value
				} else if !found || row.Value > prior {
					prior = row.Value
				}
				found = true
			}
			if prior != want {
				return ErrCheckpoint
			}
		}
	}
	return nil
}

func (r *Store[T, S]) restoreAttributes() error {
	for _, b := range r.buckets {
		for _, part := range [...]*bucketData[T]{b.base, b.pending} {
			if part == nil {
				continue
			}
			for group := range part.labels {
				if r.attributes == nil {
					r.attributes = make(map[string]map[string]keyMetadata)
				}
				if r.attributes[group] == nil {
					r.attributes[group] = make(map[string]keyMetadata)
				}
			}
		}
	}
	if len(r.attributes) == 0 {
		return nil
	}
	for m, b := range r.buckets {
		for _, part := range [...]*bucketData[T]{b.base, b.pending} {
			if part == nil {
				continue
			}
			for group, scores := range part.scores {
				keys := r.attributes[group]
				if keys == nil {
					continue
				}
				for k := range scores {
					v := part.labels[group][k]
					prior, exists := keys[k]
					if exists && prior.value != v {
						return checkpointInvalid(metadata.ErrConflict)
					}
					if !exists || m > prior.latest {
						keys[k] = keyMetadata{value: v, latest: m}
					}
				}
			}
		}
	}
	return nil
}
