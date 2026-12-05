// Package topk selects and merges bounded leaderboards in rank order.
package topk

// Select keeps the worst retained candidate at the root. Draining this heap
// into its own tail leaves the backing array in best-to-worst order.
func Select[T, E any](scores map[string]T, k int, entry func(string, T) E, ahead func(E, E) bool) []E {
	limit := min(k, len(scores))
	if limit <= 0 {
		return nil
	}
	worse := func(a, b E) bool { return ahead(b, a) }
	entries := make([]E, 0, limit)
	for key, score := range scores {
		candidate := entry(key, score)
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
	return entries
}

// Merge selects up to k entries from sorted, disjoint shard results.
func Merge[E any](shardResults [][]E, k int, ahead func(E, E) bool) []E {
	if k <= 0 {
		return nil
	}
	// Each cursor is the unread suffix of one shard. Cap the output
	// allocation by available input even when k is very large.
	cursors := make([][]E, 0, len(shardResults))
	size := 0
	for _, entries := range shardResults {
		if len(entries) > 0 {
			cursors = append(cursors, entries)
			size += min(k-size, len(entries))
		}
	}
	if size == 0 {
		return nil
	}
	first := func(a, b []E) bool { return ahead(a[0], b[0]) }
	buildHeap(cursors, first)
	out := make([]E, 0, size)
	for len(out) < size {
		shard := cursors[0]
		out = append(out, shard[0])
		if len(shard) > 1 {
			cursors[0] = shard[1:]
		} else {
			last := len(cursors) - 1
			cursors[0] = cursors[last]
			cursors = cursors[:last]
		}
		siftDown(cursors, 0, first)
	}
	return out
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
