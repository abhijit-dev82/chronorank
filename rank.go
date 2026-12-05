package chronorank

import (
	"cmp"
	"slices"
)

// Score is a numeric type supported by the ranking engine.
type Score interface {
	~int64 | ~float64
}

// RankEntry is one key and its aggregated score. Leaderboards order entries by
// descending score, breaking ties by ascending key (Go string order).
type RankEntry[T Score] struct {
	Key   string
	Score T
}

// Snapshot is an immutable ranked view. Copies share the same immutable data
// and remain valid across subsequent writes, flushes, and bucket reuse.
// The zero value is an empty leaderboard.
type Snapshot[T Score] struct {
	entries []RankEntry[T]
}

// Len returns the number of ranked entries.
func (s Snapshot[T]) Len() int { return len(s.entries) }

// At returns the entry at zero-based rank i. It panics if i is out of range.
func (s Snapshot[T]) At(i int) RankEntry[T] { return s.entries[i] }

// Entries returns a caller-owned copy in rank order. For allocation-free
// traversal, use Len and At.
func (s Snapshot[T]) Entries() []RankEntry[T] { return slices.Clone(s.entries) }

func ahead[T Score](a, b RankEntry[T]) bool {
	// cmp orders NaN below all numbers and treats two NaNs as equal. This
	// also gives independently produced float shard results a total order.
	if scoreOrder := cmp.Compare(a.Score, b.Score); scoreOrder != 0 {
		return scoreOrder > 0
	}
	return a.Key < b.Key
}

// topK keeps the worst retained candidate at the root. Draining this heap
// into its own tail leaves the backing array in best-to-worst order.
func topK[T Score](scores map[string]T, k int) Snapshot[T] {
	limit := min(k, len(scores))
	if limit <= 0 {
		return Snapshot[T]{}
	}
	worse := func(a, b RankEntry[T]) bool { return ahead(b, a) }
	entries := make([]RankEntry[T], 0, limit)
	for key, score := range scores {
		candidate := RankEntry[T]{Key: key, Score: score}
		if len(entries) < limit {
			entries = append(entries, candidate)
			if len(entries) == limit {
				buildHeap(entries, worse)
			}
		} else if ahead(candidate, entries[0]) {
			entries[0] = candidate
			siftDown(entries, 0, worse)
		}
	}
	for end := len(entries) - 1; end > 0; end-- {
		entries[0], entries[end] = entries[end], entries[0]
		siftDown(entries[:end], 0, worse)
	}
	return Snapshot[T]{entries: entries}
}

// before(a, b) reports whether a belongs nearer the root than b.
func buildHeap[E any](h []E, before func(a, b E) bool) {
	for root := len(h)/2 - 1; root >= 0; root-- {
		siftDown(h, root, before)
	}
}

func siftDown[E any](h []E, root int, before func(a, b E) bool) {
	for root < len(h)/2 {
		child := root*2 + 1
		if right := child + 1; right < len(h) && before(h[right], h[child]) {
			child = right
		}
		if !before(h[child], h[root]) {
			return
		}
		h[root], h[child] = h[child], h[root]
		root = child
	}
}
