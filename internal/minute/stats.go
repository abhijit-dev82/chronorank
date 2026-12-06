package minute

import (
	"github.com/abhijit-dev82/chronorank/internal/instrument"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

func (r *Store[T, S]) Stats() (instrument.Statistics, bool) { return r.stats.Read() }

func (r *Store[T, S]) recordWrite(b *writerBucket[T], group string, minute int64, newKey bool) {
	s := &r.stats.Live
	if minute < r.head {
		s.Late++
	}
	if !newKey {
		return
	}
	b.statsKeys++
	s.BucketKeys++
	s.CreatedBucketKeys++
	if len(b.pending.scores[group]) == 1 && !hasGroup(b.frozen, group) && !hasGroup(b.base, group) {
		b.statsGroups++
		s.BucketGroups++
	}
}

func hasGroup[T score.Score](b *bucketData[T], group string) bool {
	return b != nil && b.scores[group] != nil
}

// seedRestoredStats starts a new ingestion-counter lifetime. Restored entries
// form the baseline for churn and the next eviction, including any pending
// replacements that haven't appeared in a published generation yet.
func (r *Store[T, S]) seedRestoredStats() {
	if r.stats == nil {
		return
	}
	var live instrument.Statistics
	for _, b := range r.buckets {
		data := mergeBucket(b.base, b.pending)
		b.statsGroups, b.statsKeys = uint64(len(data.scores)), 0
		for _, keys := range data.scores {
			b.statsKeys += uint64(len(keys))
		}
		live.BucketGroups += b.statsGroups
		live.BucketKeys += b.statsKeys
		live.OccupiedBuckets++
	}
	live.CreatedBucketKeys = live.BucketKeys
	r.stats.Live = live
	g := r.current.Load()
	if g.revision == 0 {
		return
	}
	// Restore has just rebuilt the last published boards and their counters.
	published, _ := r.stats.Read()
	sample := live
	sample.AsOf = g.end
	sample.WindowKeys, sample.PublishedRows = published.WindowKeys, published.PublishedRows
	r.stats.Seed(sample)
}
