package chronorank

import (
	"io"

	"github.com/abhijit-dev82/chronorank/internal/minute"
)

var (
	// ErrCheckpoint identifies malformed, truncated or checksum-invalid checkpoints.
	ErrCheckpoint = minute.ErrCheckpoint
	// ErrCheckpointVersion indicates that this library cannot read the format version.
	ErrCheckpointVersion = minute.ErrCheckpointVersion
)

// MinuteCheckpoint pins a published generation and the unpublished aggregates
// needed to resume ingestion. It can be written more than once.
type MinuteCheckpoint[T Score] struct{ cut minute.Checkpoint[T] }

// Checkpoint captures the current state with an opaque source position. The
// caller must serialize source application and position capture (for Kafka,
// store the next offset per partition). Position bytes are copied. Capture
// pauses writes while copying pending changes and shares sealed buckets.
func (r *MinuteRanker[T]) Checkpoint(position []byte) MinuteCheckpoint[T] {
	return MinuteCheckpoint[T]{cut: r.store.Checkpoint(position)}
}

// WriteTo writes the versioned, SHA-256 checked checkpoint. It holds no engine
// locks. Commit the completed artifact atomically before acknowledging its
// position; discard partial output after any error.
func (c MinuteCheckpoint[T]) WriteTo(w io.Writer) (int64, error) { return c.cut.WriteTo(w) }

// RestoreMinuteRanker validates a trusted checkpoint and builds a fresh ranker
// with its saved configuration, revision and watermark. Use the returned
// position to replay subsequent inputs. Restore buffers the checkpoint for
// checksum verification; callers can bound artifact size with io.LimitReader.
func RestoreMinuteRanker[T Score](src io.Reader) (*MinuteRanker[T], []byte, error) {
	r := new(MinuteRanker[T])
	pos, err := r.store.Restore(src, topKWithMetadata[T])
	if err != nil {
		return nil, nil, err
	}
	return r, pos, nil
}
