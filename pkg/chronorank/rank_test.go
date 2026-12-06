package chronorank

import (
	"math"
	"math/rand"
	"slices"
	"sort"
	"strconv"
	"testing"
)

func TestTopKAgainstSort(t *testing.T) {
	rng := rand.New(rand.NewSource(123))
	scores := make(map[string]int64)
	var sorted []RankEntry[int64]
	for i := 0; i < 200; i++ {
		key := strconv.Itoa(i)
		score := rng.Int63n(20) - 10
		scores[key] = score
		sorted = append(sorted, RankEntry[int64]{Key: key, Score: score})
	}
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Score == sorted[j].Score {
			return sorted[i].Key < sorted[j].Key
		}
		return sorted[i].Score > sorted[j].Score
	})
	for _, k := range []int{-1, 0, 1, 3, 73, 150, 199, 200, math.MaxInt} {
		got := topK(scores, k)
		want := sorted[:max(0, min(k, len(sorted)))]
		if !slices.Equal(got.Entries(), want) {
			t.Errorf("k=%d: got %v, want %v", k, got.Entries(), want)
		}
	}
}

func TestSnapshotOwnsItsContents(t *testing.T) {
	type points int64
	scores := map[string]points{"a": -3, "b": -2}
	view := topK(scores, 1)
	scores["b"] = 10
	view.Entries()[0].Score = 99
	if view.Len() != 1 || view.At(0) != (RankEntry[points]{Key: "b", Score: -2}) {
		t.Fatalf("snapshot changed: %v", view.Entries())
	}
}

func TestMergeTopK(t *testing.T) {
	a := []RankEntry[int64]{{Key: "a", Score: 7}, {Key: "q", Score: 4}, {Key: "z", Score: -1}}
	b := []RankEntry[int64]{{Key: "b", Score: 7}, {Key: "c", Score: 5}}
	c := []RankEntry[int64]{{Key: "w", Score: 8}, {Key: "d", Score: -1}}
	shards := [][]RankEntry[int64]{nil, a, b, nil, c}
	expected := []RankEntry[int64]{{Key: "w", Score: 8}, {Key: "a", Score: 7}, {Key: "b", Score: 7}, {Key: "c", Score: 5}, {Key: "q", Score: 4}, {Key: "d", Score: -1}, {Key: "z", Score: -1}}
	var merger DistributedMerger[int64] = HeapMerger[int64]{}
	for _, k := range []int{-1, 0, 1, 2, 5, 7, math.MaxInt} {
		got := merger.MergeTopK(shards, k)
		want := expected[:max(0, min(k, len(expected)))]
		if !slices.Equal(got, want) {
			t.Fatalf("k=%d: got %v, want %v", k, got, want)
		}
		if len(got) > 0 {
			got[0].Key = "caller mutation"
		}
	}
	if c[0].Key != "w" || len(shards[1]) != 3 || a[0].Key != "a" {
		t.Fatal("merging modified the input")
	}
	if len(MergeTopK[int64](nil, 10)) != 0 {
		t.Fatal("empty merge produced entries")
	}
}

func TestMergeAndTopKFloatOrder(t *testing.T) {
	nan := math.NaN()
	scores := map[string]float64{"a": nan, "b": math.Inf(-1), "c": -8, "d": nan, "e": math.Inf(1)}
	want := []string{"e", "c", "b", "a", "d"}
	shards := [][]RankEntry[float64]{
		{{Key: "c", Score: -8}, {Key: "a", Score: nan}},
		{{Key: "e", Score: math.Inf(1)}, {Key: "b", Score: math.Inf(-1)}, {Key: "d", Score: nan}},
	}
	for _, entries := range [][]RankEntry[float64]{topK(scores, 10).Entries(), MergeTopK(shards, 10)} {
		var keys []string
		for _, entry := range entries {
			keys = append(keys, entry.Key)
		}
		if !slices.Equal(keys, want) {
			t.Errorf("got %v, want %v", keys, want)
		}
	}
}
