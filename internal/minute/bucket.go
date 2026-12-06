package minute

import (
	"maps"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

type bucket[T score.Score] map[string]map[string]T
type labels map[string]map[string]metadata.Object

// A bucketData contains one minute's absolute aggregates, optionally with
// metadata. A detached bucket is immutable, including its nested maps.
type bucketData[T score.Score] struct {
	scores  bucket[T]
	labels  labels
	samples samples[T]
}

type writerBucket[T score.Score] struct {
	statsGroups, statsKeys uint64         // writer-owned when statistics are enabled
	base                   *bucketData[T] // complete state as of the last merge
	frozen                 *bucketData[T] // changes being published; readers never mutate them
	pending                *bucketData[T] // writer-owned replacements since detachment
}

func (b *bucketData[T]) lookup(group, key string) (T, bool) {
	if b != nil {
		v, ok := b.scores[group][key]
		return v, ok
	}
	var zero T
	return zero, false
}

func (b *writerBucket[T]) write(group, key string, value T, label metadata.Object, mode score.Mode) (newKey, changed bool) {
	prior, found := b.pending.lookup(group, key)
	if !found {
		if prior, found = b.frozen.lookup(group, key); !found {
			prior, found = b.base.lookup(group, key)
		}
	}
	if mode == score.Sum {
		value += prior
	} else if found && prior >= value {
		value = prior
	}
	if found && prior == value {
		return false, false
	}
	if b.pending == nil {
		b.pending = new(bucketData[T])
	}
	if b.pending.scores == nil {
		b.pending.scores = make(bucket[T])
	}
	values := b.pending.scores[group]
	if values == nil {
		values = make(map[string]T)
		b.pending.scores[group] = values
	}
	values[key] = value
	if label != (metadata.Object{}) {
		if b.pending.labels == nil {
			b.pending.labels = make(labels)
		}
		attributes := b.pending.labels[group]
		if attributes == nil {
			attributes = make(map[string]metadata.Object)
			b.pending.labels[group] = attributes
		}
		attributes[key] = label
	}
	return !found, true
}

// Merge only the changed groups. This may copy a large corrected group, but
// all the copies happen on the publisher, outside the write lock. Unchanged
// minutes and groups remain shared with every view that still references them.
func mergeBucket[T score.Score](base, patch *bucketData[T]) *bucketData[T] {
	if patch == nil {
		return base
	}
	if base == nil {
		return patch
	}
	return &bucketData[T]{scores: mergeGroups(base.scores, patch.scores), labels: mergeGroups(base.labels, patch.labels), samples: mergeSamples(base.samples, patch.samples)}
}

func mergeGroups[M ~map[string]map[string]V, V any](base, patch M) M {
	if len(base) == 0 {
		return patch
	}
	if len(patch) == 0 {
		return base
	}
	merged := maps.Clone(base)
	for group, updates := range patch {
		values := base[group]
		if len(values) == 0 {
			merged[group] = updates
			continue
		}
		values = maps.Clone(values)
		maps.Copy(values, updates)
		merged[group] = values
	}
	return merged
}
