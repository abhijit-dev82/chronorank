package chronorank

// DistributedMerger combines sorted, key-disjoint shard leaderboards.
type DistributedMerger[T Score] interface {
	MergeTopK(shardResults [][]RankEntry[T], k int) []RankEntry[T]
}

// HeapMerger implements DistributedMerger. Its zero value is ready for use.
type HeapMerger[T Score] struct{}

// MergeTopK delegates to the package function of the same name.
func (HeapMerger[T]) MergeTopK(shardResults [][]RankEntry[T], k int) []RankEntry[T] {
	return MergeTopK(shardResults, k)
}

// MergeTopK returns up to k entries from separately ranked shards. Each
// shard must supply its top k (or all of its entries if smaller), ordered by
// descending score and ascending key for ties. Float NaNs rank last.
// Each key must belong to exactly one shard. Repeated keys are emitted as
// separate entries, so route by key before aggregating a distributed sum.
//
// The inputs are left intact and the returned slice belongs to the caller.
// For S shards the work is O(S + k log(S+1)), with O(S) auxiliary space.
func MergeTopK[T Score](shardResults [][]RankEntry[T], k int) []RankEntry[T] {
	if k <= 0 {
		return nil
	}
	// Each cursor is the unread suffix of one shard. Cap the output
	// allocation by available input even when k is very large.
	cursors := make([][]RankEntry[T], 0, len(shardResults))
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
	first := func(a, b []RankEntry[T]) bool { return ahead(a[0], b[0]) }
	buildHeap(cursors, first)
	out := make([]RankEntry[T], 0, size)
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
