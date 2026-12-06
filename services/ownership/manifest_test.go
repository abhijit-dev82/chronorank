package ownership

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

func board(scores map[string]int64, k int) []chronorank.RankEntry[int64] {
	var out []chronorank.RankEntry[int64]
	for key, score := range scores {
		out = append(out, chronorank.RankEntry[int64]{Key: key, Score: score})
	}
	slices.SortFunc(out, func(a, b chronorank.RankEntry[int64]) int {
		if a.Score > b.Score {
			return -1
		}
		if a.Score < b.Score {
			return 1
		}
		return strings.Compare(a.Key, b.Key)
	})
	return out[:min(len(out), k)]
}

func TestSingleOwnerBeforeTruncation(t *testing.T) {
	m := Manifest{Scope: "scope", Epoch: 1, Topic: "ranks", Owners: []string{"east", "west", "east"}}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{1, 10, 73} {
		expect := map[string]int64{}
		shards := map[string]map[string]int64{"west": {}, "east": {}}
		add := func(group, key string, score int64) {
			expect[key] += score
			for id, scores := range shards {
				take, err := m.Admit(m.Topic, id, group, key, m.Partition(key))
				if err != nil {
					t.Fatal(err)
				}
				if take {
					scores[key] += score
				}
			}
		}
		add("g1", "x", 6)
		add("g2", "x", 6)
		for i := range 250 {
			add("g3", fmt.Sprintf("key-%06d", i), int64(10-i%8))
		}
		for i := range 111 {
			add("g1", "negative", int64(-i))
		}
		if got := m.Owner("g1", "x"); got != m.Owner("g2", "x") {
			t.Fatal("cross-group rollup split")
		}
		got := chronorank.MergeTopK([][]chronorank.RankEntry[int64]{board(shards["west"], n), board(shards["east"], n)}, n)
		if want := board(expect, n); !slices.Equal(got, want) || got[0].Key != "x" || got[0].Score != 12 {
			t.Fatalf("k=%d got %v, want %v", n, got, want)
		}
	}
	for _, id := range m.Owners {
		if _, err := m.Admit(m.Topic, id, "g", "x", (m.Partition("x")+1)%len(m.Owners)); err == nil {
			t.Fatal("accepted split contribution")
		}
	}
}

func TestPartitionContractAndCut(t *testing.T) {
	m := Manifest{Scope: "s", Epoch: 1, Topic: "t", Owners: make([]string, 256)}
	if got := m.Partition("abc"); got != 234 {
		t.Errorf("partition = %d, want SHA256(abc) first eight bytes big-endian mod 256 = 234", got)
	}
	m.Owners = []string{"a", "b"}
	for _, invalid := range []Cut{{0: 0}, {0: 0, 2: 0}, {0: -1, 1: 0}} {
		if invalid.Validate(m) == nil {
			t.Errorf("accepted %v", invalid)
		}
	}
	if (Cut{0: 20}).Covers(Cut{0: 20, 1: 0}) {
		t.Error("missing partition 1 treated as offset zero")
	}
}

func BenchmarkOwnershipAdmission(b *testing.B) {
	m := Manifest{Scope: "flows", Epoch: 201, Topic: "flows", Owners: []string{"a", "b", "a", "b"}}
	key := "10.2.3.4:31575/10.9.8.7:6443/TCP"
	p := m.Partition(key)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := m.Admit(m.Topic, "a", "tenant-981", key, p); err != nil {
			b.Fatal(err)
		}
	}
}
