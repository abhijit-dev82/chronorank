package ring

import (
	"time"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

// Each occupied bucket carries references to immutable objects for its
// annotated keys. The raw event log never carries a copy of the object.
type attributes map[string]metadata.Object

func (a attributes) lookup() func(string) metadata.Object {
	if len(a) == 0 {
		return nil
	}
	return func(key string) metadata.Object { return a[key] }
}

type keyIdentity struct {
	latest time.Time
	value  metadata.Object
}

func (s *state[T, S]) acceptMetadata(at, cutoff time.Time, key string, value metadata.Object) (metadata.Object, error) {
	if s.identities == nil {
		if value == (metadata.Object{}) {
			return value, nil
		}
		s.startTrackingMetadata(cutoff)
	}
	if previous, ok := s.identities[key]; ok && !previous.latest.Before(cutoff) {
		if previous.value != value {
			return metadata.Object{}, metadata.ErrConflict
		}
		if !at.After(previous.latest) {
			return previous.value, nil
		}
		value = previous.value // retain one backing object for this key
	}
	s.identities[key] = keyIdentity{latest: at, value: value}
	return value, nil
}

// A metadata-free engine needs no per-key identity table. If metadata first
// appears after startup, seed the table once from the retained event log so
// existing unannotated keys also get consistent conflict checks.
func (s *state[T, S]) startTrackingMetadata(cutoff time.Time) {
	s.identities = make(map[string]keyIdentity)
	base := s.layout.levels[0]
	for i := base.offset; i <= base.overflow(); i++ {
		b := &s.buckets[i]
		if b.events.count == 0 || b.windowStart+base.seconds <= cutoff.Unix() {
			continue
		}
		start := time.Unix(b.windowStart, 0).UTC()
		left := b.events.count
		for _, page := range b.events.pages {
			n := min(left, eventsPerPage)
			for _, event := range page[:n] {
				at := start.Add(event.offset)
				if at.Before(cutoff) {
					continue
				}
				old, ok := s.identities[event.key]
				if !ok || at.After(old.latest) {
					s.identities[event.key] = keyIdentity{latest: at}
				}
			}
			left -= n
		}
	}
}

func (b *writeBucket[T, S]) combine(key string, value T, attrs metadata.Object, mode score.Mode) {
	score.Combine(b.scores, key, value, mode)
	if attrs != (metadata.Object{}) {
		if b.metadata == nil {
			b.metadata = make(attributes)
		}
		b.metadata[key] = attrs
	} else if b.metadata != nil {
		// A partly expired bucket may contain an older lifetime of this key.
		delete(b.metadata, key)
	}
	b.dirty = true
}
