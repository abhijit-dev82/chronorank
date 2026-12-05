// Package rankapi defines the HTTP contract shared by ranking workers and the query service.
package rankapi

import (
	"errors"
	"net/url"
	"strconv"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

// MaxK is the number of entries each example worker retains per leaderboard.
const MaxK = 100

// LegacyMetricID identifies the score used by workers predating configurable
// projections. Their responses omit the metric_id field.
const LegacyMetricID = "json:bytes"

// Board contains one worker's Top-K over a window ending at AsOf (exclusive).
type Board struct {
	MetricID string                        `json:"metric_id"`
	AsOf     time.Time                     `json:"as_of"`
	Entries  []chronorank.RankEntry[int64] `json:"entries"`
}

// ParseWindowK requires one positive whole-minute window and defaults k to 10.
func ParseWindowK(q url.Values) (time.Duration, int, error) {
	width, err := time.ParseDuration(q.Get("window"))
	if err != nil || len(q["window"]) != 1 || width < time.Minute || width%time.Minute != 0 {
		return 0, 0, errors.New("window must be a positive whole number of minutes, such as 15m")
	}
	k := 10
	if values, ok := q["k"]; ok {
		if len(values) != 1 {
			return 0, 0, errors.New("provide k once")
		}
		k, err = strconv.Atoi(values[0])
		if err != nil || k < 1 || k > MaxK {
			return 0, 0, errors.New("k must be between 1 and 100")
		}
	}
	return width, k, nil
}

// ParseEnd accepts an RFC3339 timestamp on a UTC minute boundary.
func ParseEnd(s string) (time.Time, error) {
	end, err := time.Parse(time.RFC3339, s)
	if err != nil || end.IsZero() || end.Second() != 0 || end.Nanosecond() != 0 {
		return time.Time{}, errors.New("end must be an RFC3339 timestamp on a minute boundary")
	}
	return end.UTC(), nil
}
