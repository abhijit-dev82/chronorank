package minute

import "github.com/abhijit-dev82/chronorank/internal/metadata"

// A group needs one immutable object per live key, shared by every window.
// The newest occupied minute determines when the writer may forget that key.
type keyMetadata struct {
	value  metadata.Object
	latest int64
}

func (r *Store[T, S]) trackMetadata(group, key string, value metadata.Object, minute int64) error {
	keys := r.attributes[group]
	if keys == nil {
		if value == (metadata.Object{}) {
			return nil
		}
		// The group may have received records without metadata before its
		// first annotated event. Index those keys once to detect conflicts.
		keys = make(map[string]keyMetadata)
		for m, b := range r.buckets {
			for _, layer := range [...]*bucketData[T]{b.base, b.frozen, b.pending} {
				if layer == nil {
					continue
				}
				for k := range layer.scores[group] {
					if prior, exists := keys[k]; !exists || m > prior.latest {
						keys[k] = keyMetadata{latest: m}
					}
				}
			}
		}
		if r.attributes == nil {
			r.attributes = make(map[string]map[string]keyMetadata)
		}
		r.attributes[group] = keys
	}
	// Validate before advancing the head. A rejected event must leave the
	// current publication boundary and all accumulated scores unchanged.
	cutoff := max(r.head, minute) - r.retention
	if prior, exists := keys[key]; exists && prior.latest >= cutoff {
		if prior.value != value {
			return metadata.ErrConflict
		}
		if minute > prior.latest {
			prior.latest = minute
			keys[key] = prior
		}
		return nil
	}
	keys[key] = keyMetadata{value: value, latest: minute}
	return nil
}

func (r *Store[T, S]) expireMetadata(minute int64, b *writerBucket[T]) {
	for _, layer := range [...]*bucketData[T]{b.base, b.frozen, b.pending} {
		if layer == nil {
			continue
		}
		for group, scores := range layer.scores {
			keys := r.attributes[group]
			if keys == nil {
				continue
			}
			for key := range scores {
				if keys[key].latest == minute {
					delete(keys, key)
				}
			}
			if len(keys) == 0 {
				delete(r.attributes, group)
			}
		}
	}
	if len(r.attributes) == 0 {
		r.attributes = nil
	}
}
