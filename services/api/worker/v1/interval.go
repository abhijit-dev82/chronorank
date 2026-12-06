package workerv1

import (
	"errors"
	"math"
	"time"
)

// Bounds validates the wire representation and returns the requested UTC
// half-open interval. A present start selects the certified millisecond form.
func (q *TopKRequest) Bounds() (start, end time.Time, err error) {
	if q.GetEnd().CheckValid() != nil || q.End.AsTime().IsZero() {
		return start, end, errors.New("valid end timestamp required")
	}
	end = q.End.AsTime()
	if q.Start != nil {
		if q.Revision == "" || q.WindowMinutes != 0 || q.Start.CheckValid() != nil {
			return start, end, errors.New("explicit start requires a certified revision, a valid timestamp and no window_minutes")
		}
		start = q.Start.AsTime()
		if start.IsZero() || !start.Before(end) || start.Nanosecond()%int(time.Millisecond) != 0 || end.Nanosecond()%int(time.Millisecond) != 0 {
			return start, end, errors.New("start and end must be ordered, millisecond-aligned timestamps")
		}
		return start, end, nil
	}
	if end.Second() != 0 || end.Nanosecond() != 0 {
		return start, end, errors.New("end must be a UTC minute boundary")
	}
	if q.WindowMinutes < 1 || q.WindowMinutes > math.MaxInt64/int64(time.Minute) {
		return start, end, errors.New("window_minutes must be positive and fit in a Go duration")
	}
	return end.Add(-time.Duration(q.WindowMinutes) * time.Minute), end, nil
}
