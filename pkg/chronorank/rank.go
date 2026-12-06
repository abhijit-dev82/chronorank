package chronorank

import (
	"cmp"
	"encoding/json"
	"slices"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/topk"
)

// Metadata is an immutable JSON object attached to a ranked key. Its zero
// value denotes absence. Copies share the same immutable data.
type Metadata = metadata.Object

// ParseMetadata copies a JSON object into immutable storage. An empty input
// denotes absence. Object key order and whitespace do not affect equality.
func ParseMetadata(data []byte) (Metadata, error) { return metadata.Parse(data) }

// Score is a numeric type supported by the ranking engine.
type Score interface {
	~int64 | ~float64
}

// RankEntry is one key and its aggregated score. Leaderboards order entries by
// descending score, breaking ties by ascending key (Go string order).
type RankEntry[T Score] struct {
	Key      string
	Score    T
	Metadata Metadata `json:"metadata,omitempty"`
}

// MarshalJSON preserves the original wire format when metadata is absent.
func (e RankEntry[T]) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Key      string
		Score    T
		Metadata json.RawMessage `json:"metadata,omitempty"`
	}{e.Key, e.Score, e.Metadata.Bytes()})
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

func topK[T Score](scores map[string]T, k int) Snapshot[T] {
	return Snapshot[T]{entries: topk.Select(scores, k, func(key string, value T) RankEntry[T] {
		return RankEntry[T]{Key: key, Score: value}
	}, ahead[T])}
}

// Attach metadata only to the final winners. It does not affect ordering.
func topKWithMetadata[T Score](scores map[string]T, k int, lookup func(string) Metadata) Snapshot[T] {
	s := topK(scores, k)
	if lookup != nil {
		for i := range s.entries {
			s.entries[i].Metadata = lookup(s.entries[i].Key)
		}
	}
	return s
}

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
	return topk.Merge(shardResults, k, ahead[T])
}
