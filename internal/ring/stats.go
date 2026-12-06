package ring

import (
	"time"

	"github.com/abhijit-dev82/chronorank/internal/instrument"
)

func (e *Engine[T, E, S]) Stats() (instrument.Statistics, bool) { return e.stats.Read() }

func (s *state[T, S]) recordWrite(now, at time.Time, err error) {
	if err != nil {
		s.stats.Live.Rejected++
		return
	}
	s.stats.Live.Accepted++
	width := s.layout.levels[0].seconds
	if floorSecond(at.Unix(), width) < floorSecond(now.Unix(), width) {
		s.stats.Live.Late++
	}
}

func (s *state[T, S]) sample(now time.Time, maxK int) instrument.Statistics {
	sample := s.stats.Live
	sample.AsOf = now
	for i := range s.buckets {
		n := len(s.buckets[i].scores)
		if n == 0 {
			continue
		}
		sample.OccupiedBuckets++
		sample.BucketKeys += uint64(n)
		sample.PublishedRows += uint64(min(maxK, n))
	}
	sample.BucketGroups = sample.OccupiedBuckets // the raw engine has a single implicit group
	sample.CreatedBucketKeys = sample.BucketKeys + sample.EvictedBucketKeys
	return sample
}
