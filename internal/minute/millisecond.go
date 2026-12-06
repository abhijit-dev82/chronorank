package minute

import (
	"maps"
	"slices"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/score"
)

const millisecondsPerMinute = 60000

// Only the optional index allocates these maps. Each key's slice follows
// arrival order, including late arrivals. A point read visits only that key.
type sample[T score.Score] struct {
	Value  T
	Offset uint16
}

type samples[T score.Score] map[string]map[string][]sample[T]

func millisecondOffset(t time.Time) uint16 {
	s := t.Unix() % 60
	if s < 0 {
		s += 60
	}
	return uint16(s*1000 + int64(t.Nanosecond()/int(time.Millisecond)))
}

func (b *writerBucket[T]) appendSample(group, key string, s sample[T]) {
	if b.pending == nil {
		b.pending = new(bucketData[T])
	}
	if b.pending.samples == nil {
		b.pending.samples = make(samples[T])
	}
	keys := b.pending.samples[group]
	if keys == nil {
		keys = make(map[string][]sample[T])
		b.pending.samples[group] = keys
	}
	keys[key] = append(keys[key], s)
}

func mergeSamples[T score.Score](base, patch samples[T]) samples[T] {
	if len(base) == 0 {
		return patch
	}
	if len(patch) == 0 {
		return base
	}
	out := maps.Clone(base)
	for group, updates := range patch {
		keys := base[group]
		if len(keys) == 0 {
			out[group] = updates
			continue
		}
		keys = maps.Clone(keys)
		for key, fresh := range updates {
			if old := keys[key]; len(old) > 0 {
				// The old slice may still be reachable from a pinned view.
				fresh = slices.Concat(old, fresh)
			}
			keys[key] = fresh
		}
		out[group] = keys
	}
	return out
}

// A query uses complete aggregates for the interior, and includes an end
// minute in the scan only when some of that minute belongs to the interval.
type minuteSpan struct {
	first, stop int64
	left, right uint16
}

func span(start, end time.Time) minuteSpan {
	s := minuteSpan{first: eventMinute(start), stop: eventMinute(end), left: millisecondOffset(start), right: millisecondOffset(end)}
	if s.right != 0 && !start.Equal(end) {
		s.stop++
	}
	return s
}

func (s minuteSpan) limits(minute int64) (lo, hi uint16, partial bool) {
	hi = millisecondsPerMinute
	if minute == s.first {
		lo = s.left
	}
	if minute == s.stop-1 && s.right != 0 {
		hi = s.right
	}
	return lo, hi, lo > 0 || hi < millisecondsPerMinute
}

func foldSamples[T score.Score](rows []sample[T], lo, hi uint16, mode score.Mode) (value T, found bool) {
	for _, row := range rows {
		if row.Offset < lo || row.Offset >= hi {
			continue
		}
		if mode == score.Sum {
			value += row.Value
		} else if !found || row.Value > value {
			value = row.Value
		}
		found = true
	}
	return value, found
}
