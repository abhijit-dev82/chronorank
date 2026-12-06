package query

import (
	"errors"
	"net/url"
	"strconv"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
)

// Explicit bounds select the millisecond protocol even on minute boundaries.
// With window alone, the publication supplies the exclusive end.
func parseStrictInterval(p url.Values) (start, end time.Time, windowMinutes int64, err error) {
	if p.Has("start") {
		if p.Has("window") || !p.Has("end") {
			err = errors.New("provide both start and end without window for an exact interval")
			return
		}
		start, err = parseMillisecond(p.Get("start"))
		if err != nil {
			return
		}
		end, err = parseMillisecond(p.Get("end"))
		if err == nil && !start.Before(end) {
			err = errors.New("start must precede end")
		}
		return
	}
	width, err := time.ParseDuration(p.Get("window"))
	if err != nil || width < time.Minute || width%time.Minute != 0 {
		return start, end, 0, errors.New("provide a positive whole-minute window or explicit start and end")
	}
	if p.Has("end") {
		end, err = parseMillisecond(p.Get("end"))
		if err == nil && (end.Second() != 0 || end.Nanosecond() != 0) {
			err = errors.New("end must be a minute boundary when using window")
		}
	}
	return start, end, int64(width / time.Minute), err
}

func parseMillisecond(value string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || t.IsZero() || t.UTC().Year() < 1 || t.UTC().Year() > 9999 ||
		len(value) < 20 || value[13] != ':' || value[19] == ',' {
		return time.Time{}, errors.New("bounds must be RFC3339 timestamps")
	}
	// Go's RFC3339 parser also accepts offsets such as +24:00 or +00:60.
	if n := len(value); value[n-1] != 'Z' && (value[n-5:n-3] > "23" || value[n-2:] > "59") {
		return time.Time{}, errors.New("invalid RFC3339 timezone offset")
	}
	// time.Parse silently truncates digits after nanoseconds. Check the text
	// so even sub-nanosecond values cannot silently change the interval.
	if value[19] == '.' {
		for i := 20; i < len(value) && value[i] >= '0' && value[i] <= '9'; i++ {
			if i >= 23 && value[i] != '0' {
				return time.Time{}, errors.New("exact bounds must be millisecond-aligned")
			}
		}
	}
	return t.UTC(), nil
}

func parseStrictK(p url.Values) (int, error) {
	if !p.Has("k") {
		return 10, nil
	}
	k, err := strconv.Atoi(p.Get("k"))
	if err != nil || k < 1 || k > rankapi.MaxK {
		return 0, errors.New("k must be between 1 and 100")
	}
	return k, nil
}
