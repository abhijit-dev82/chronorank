package chronorank

import (
	"fmt"
	"runtime"
	"slices"
	"sort"
	"sync"
	"testing"
	"time"
)

// All publishers in a round use the same end. Writers racing that end write
// the open minute, so exactly one new revision is possible. After publishers
// return, accept a late correction (and reject its invalid suffix). This gives
// an independent oracle for every revision without serializing production calls
// on a test lock or relying on observing a short-lived generation by polling.
func TestConcurrentPublicationSerialOracle(t *testing.T) {
	const rounds, writers = 12, 4
	start := time.Unix(1_800_000_000, 0).UTC().Truncate(time.Minute)
	widths := []time.Duration{time.Minute, 3 * time.Minute, 5 * time.Minute}
	r := newTestMinutes[int64](t, MinuteConfig{Retention: 5 * time.Minute, Windows: widths, MaxK: 4})
	groups := []string{"hot", "g0", "g1", "g2", "g3", "absent"}
	type interval struct {
		group string
		width time.Duration
	}
	want := make([]map[interval][]RankEntry[int64], rounds)
	onTime := make([][writers][]WindowEvent[int64], rounds)
	late := make([][writers][]WindowEvent[int64], rounds)
	var history []WindowEvent[int64]
	for round := 0; round < rounds; round++ {
		end := start.Add(time.Duration(round) * time.Minute)
		want[round] = make(map[interval][]RankEntry[int64])
		for _, width := range widths {
			for _, group := range groups {
				values := make(map[string]int64)
				for _, e := range history {
					if e.Group == group && !e.At.Before(end.Add(-width)) && e.At.Before(end) {
						values[e.Key] += e.Score
					}
				}
				var board []RankEntry[int64]
				for key, val := range values {
					board = append(board, RankEntry[int64]{Key: key, Score: val})
				}
				sort.Slice(board, func(i, j int) bool {
					if board[i].Score == board[j].Score {
						return board[i].Key < board[j].Key
					}
					return board[i].Score > board[j].Score
				})
				want[round][interval{group, width}] = board[:min(4, len(board))]
			}
		}
		for w := 0; w < writers; w++ {
			g := fmt.Sprintf("g%d", w)
			batch := []WindowEvent[int64]{
				{At: end, Group: "hot", Key: "shared", Score: int64(w - 1)},
				{At: end, Group: "hot", Key: fmt.Sprintf("churn%d", (round+w)%10), Score: int64(2*w + 1)},
				{At: end, Group: g, Key: "shared", Score: int64(round)},
			}
			correction := WindowEvent[int64]{At: end.Add(-time.Minute), Group: g, Key: "late", Score: int64(w + 1)}
			onTime[round][w] = batch
			late[round][w] = []WindowEvent[int64]{correction, {At: end.Add(-6 * time.Minute), Group: g, Key: "expired", Score: 10}, {At: end, Group: g, Key: "suffix", Score: 10000}}
			history = append(history, batch...)
			history = append(history, correction)
		}
	}
	verify := func(v MinuteView[int64]) {
		if v.Revision() == 0 {
			return
		}
		i := int(v.Revision() - 1)
		if i < 0 || i >= rounds || !v.AsOf().Equal(start.Add(time.Duration(i)*time.Minute)) {
			t.Errorf("unexpected revision %d at %v", v.Revision(), v.AsOf())
			return
		}
		for q, expected := range want[i] {
			board, err := v.Top(q.group, q.width)
			if err != nil || !slices.Equal(board.Entries(), expected) {
				t.Errorf("revision %d %s/%s got %v (%v), want %v", v.Revision(), q.group, q.width, board.Entries(), err, expected)
				return
			}
		}
	}
	// Readers repeatedly inspect current and previously pinned views while
	// writers are accepting batches and publishers are replacing generations.
	done := make(chan struct{})
	var readers sync.WaitGroup
	for n := 0; n < 3; n++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			var pinned MinuteView[int64]
			for {
				select {
				case <-done:
					verify(pinned)
					return
				default:
				}
				v := r.View()
				verify(v)
				verify(pinned)
				if v.Revision()%3 == 1 {
					pinned = v
				}
				runtime.Gosched()
			}
		}()
	}
	defer func() { close(done); readers.Wait() }()
	held := make([]MinuteView[int64], 0, rounds)
	for round := 0; round < rounds; round++ {
		end := start.Add(time.Duration(round) * time.Minute)
		var wg sync.WaitGroup
		gate := make(chan struct{})
		for w := 0; w < writers; w++ {
			batch := onTime[round][w]
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-gate
				if n, err := r.WriteBatch(batch); err != nil || n != len(batch) {
					t.Errorf("write count=%d err=%v", n, err)
				}
			}()
		}
		for n := 0; n < 3; n++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-gate
				if err := r.Publish(end); err != nil {
					t.Errorf("publish: %v", err)
					return
				}
				verify(r.View())
			}()
		}
		close(gate)
		wg.Wait()
		v := r.View()
		if got := v.Revision(); got != uint64(round+1) {
			t.Fatalf("expected every revision, round %d got revision %d", round, got)
		}
		held = append(held, v)
		for w := 0; w < writers; w++ {
			batch := late[round][w]
			wg.Add(1)
			go func() {
				defer wg.Done()
				if n, err := r.WriteBatch(batch); n != 1 || err != ErrExpired {
					t.Errorf("late accepted prefix=%d err=%v", n, err)
				}
			}()
		}
		wg.Wait()
	}
	for _, v := range held {
		verify(v)
	}
}
