package metric_test

import (
	"fmt"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	"github.com/abhijit-dev82/chronorank/pkg/metric"
)

func ExampleNewJSONInt64() {
	records := []string{
		`{"traffic":{"bytes":1000,"packets":1}}`,
		`{"traffic":{"bytes":100,"packets":8}}`,
	}
	keys := []string{"upload", "health-check"}
	end := time.Date(2026, 4, 1, 10, 15, 0, 0, time.UTC)
	for _, field := range []string{"traffic.bytes", "traffic.packets"} {
		readScore, err := metric.NewJSONInt64(field)
		if err != nil {
			panic(err)
		}
		ranker, err := chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{})
		if err != nil {
			panic(err)
		}
		var events []chronorank.WindowEvent[int64]
		for i, record := range records {
			score, err := readScore([]byte(record))
			if err != nil {
				panic(err)
			}
			events = append(events, chronorank.WindowEvent[int64]{At: end.Add(-time.Minute), Key: keys[i], Score: score})
		}
		if _, err := ranker.WriteBatch(events); err != nil {
			panic(err)
		}
		if err := ranker.Publish(end); err != nil {
			panic(err)
		}
		board, err := ranker.View().Top("", 5*time.Minute)
		if err != nil {
			panic(err)
		}
		entry := board.At(0)
		fmt.Println(field, entry.Key, entry.Score)
	}
	// Output:
	// traffic.bytes upload 1000
	// traffic.packets health-check 8
}
