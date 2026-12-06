package chronorank_test

import (
	"fmt"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

func ExampleMinuteRanker() {
	const five, fifteen = 5 * time.Minute, 15 * time.Minute
	ranker, err := chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{
		Retention: 4 * time.Hour,
		Windows:   []time.Duration{five, fifteen},
		MaxK:      1,
	})
	if err != nil {
		panic(err)
	}
	end := time.Date(2026, 4, 1, 10, 15, 0, 0, time.UTC)
	_, err = ranker.WriteBatch([]chronorank.WindowEvent[int64]{
		{At: end.Add(-9 * time.Minute), Group: "east", Key: "alpha", Score: 12},
		{At: end.Add(-4 * time.Minute), Group: "east", Key: "beta", Score: 7},
		{At: end.Add(-2 * time.Minute), Group: "west", Key: "alpha", Score: 3},
	})
	if err != nil {
		panic(err)
	}
	if err := ranker.Publish(end); err != nil {
		panic(err)
	}

	view := ranker.View()
	for _, group := range []string{"east", "west"} {
		for _, width := range []time.Duration{five, fifteen} {
			board, err := view.Top(group, width)
			if err != nil {
				panic(err)
			}
			entry := board.At(0)
			fmt.Println(group, width, entry.Key, entry.Score)
		}
	}
	// Output:
	// east 5m0s beta 7
	// east 15m0s alpha 12
	// west 5m0s alpha 3
	// west 15m0s alpha 3
}
