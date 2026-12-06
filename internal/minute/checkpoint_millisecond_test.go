package minute

import (
	"errors"
	"math"
	"testing"

	"github.com/abhijit-dev82/chronorank/internal/score"
)

func TestCheckpointValidatesRetainedSamples(t *testing.T) {
	base := &bucketData[float64]{scores: bucket[float64]{"g": {"k": 5}}}
	for _, tc := range []struct {
		name         string
		offset       uint16
		value, total float64
		fine         bool
	}{
		{"offset outside minute", 60000, 1, 6, true},
		{"invalid sample", 1, math.NaN(), 6, true},
		{"disagrees with aggregate", 1, 2, 6, true},
		{"minute format contains detail", 1, 1, 6, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			part := &bucketData[float64]{
				scores:  bucket[float64]{"g": {"k": tc.total}},
				samples: samples[float64]{"g": {"k": {{Offset: tc.offset, Value: tc.value}}}},
			}
			if err := part.validateScores(base, tc.fine, score.Sum); !errors.Is(err, ErrCheckpoint) {
				t.Fatal(err)
			}
		})
	}
}
