package minute

import (
	"errors"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/score"
)

var (
	ErrUnpublished = errors.New("chronorank: no minute generation has been published")
	ErrIncomplete  = errors.New("chronorank: source completeness is unknown or behind the requested interval")
)

func (v View[T, S]) Revision() uint64 {
	if v.g == nil {
		return 0
	}
	return v.g.revision
}

func (v View[T, S]) Watermark() (time.Time, bool) {
	if v.g == nil {
		return time.Time{}, false
	}
	return v.g.watermark, !v.g.watermark.IsZero()
}

func (v View[T, S]) validateRange(start, end time.Time) error {
	aligned := func(t time.Time) bool {
		if v.g != nil && v.g.milliseconds {
			return t.Nanosecond()%int(time.Millisecond) == 0
		}
		return t.Unix()%60 == 0 && t.Nanosecond() == 0
	}
	if !aligned(start) || !aligned(end) || start.After(end) {
		return score.ErrPeriod
	}
	if v.Revision() == 0 {
		return ErrUnpublished
	}
	if end.After(v.g.end) {
		return score.ErrFuture
	}
	if start.Before(v.g.end.Add(-time.Duration(v.g.retention) * time.Minute)) {
		return score.ErrExpired
	}
	return nil
}

func (v View[T, S]) Coverage(start, end time.Time) error {
	if err := v.validateRange(start, end); err != nil {
		return err
	}
	if wm, ok := v.Watermark(); !ok || end.After(wm) {
		return ErrIncomplete
	}
	return nil
}
