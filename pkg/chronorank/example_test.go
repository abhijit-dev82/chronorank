package chronorank_test

import (
	"fmt"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

func Example() {
	now := time.Date(2026, 4, 1, 10, 35, 0, 0, time.UTC)
	engine, err := chronorank.New[int64](chronorank.Config{
		MaxK: 10,
		Now:  func() time.Time { return now },
	})
	if err != nil {
		panic(err)
	}
	defer engine.Close()

	_, err = engine.WriteBatch([]chronorank.Event[int64]{
		{At: now.Add(-20 * time.Minute), Key: "red", Score: 10},
		{At: now.Add(-3 * time.Minute), Key: "blue", Score: 7},
		{At: now.Add(-time.Minute), Key: "red", Score: 2},
	})
	if err != nil {
		panic(err)
	}
	if err := engine.Flush(); err != nil {
		panic(err)
	}

	view := engine.View()
	lastFive, err := view.Rolling(view.AsOf(), 5*time.Minute)
	if err != nil {
		panic(err)
	}
	thisHour, err := view.Aligned(view.AsOf(), time.Hour)
	if err != nil {
		panic(err)
	}
	for _, view := range []chronorank.Snapshot[int64]{lastFive, thisHour} {
		entry := view.At(0)
		fmt.Println(entry.Key, entry.Score)
	}
	// Output:
	// blue 7
	// red 12
}
