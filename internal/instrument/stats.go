// Package instrument provides bounded, backend-neutral publication statistics.
package instrument

import (
	"sync/atomic"
	"time"
)

// Statistics describes one successfully published cut. Sizes count logical
// map entries and rows, in units rather than bytes. A key appearing in three
// buckets counts three times. Counters restart when a ranker is constructed.
type Statistics struct {
	AsOf              time.Time
	OccupiedBuckets   uint64        // All writer buckets retained at the cut, including the open bucket.
	BucketGroups      uint64        // Nonempty (bucket, group) pairs.
	BucketKeys        uint64        // Nonempty (bucket, group, key) entries across retained buckets.
	WindowKeys        uint64        // Additional entries in maintained rolling score tables.
	PublishedRows     uint64        // Total rows visible in the pre-ranked boards.
	CreatedBucketKeys uint64        // Cumulative bucket-key entries created.
	EvictedBucketKeys uint64        // Cumulative bucket-key entries expired.
	Accepted          uint64        // Cumulative accepted contributions, including late arrivals.
	Late              uint64        // Accepted contributions in a minute/base bucket preceding the current one.
	Rejected          uint64        // First rejected contribution of each failed write, excluding unexamined suffixes.
	PublishDuration   time.Duration // Elapsed time to capture and build this publication.
}

// Collector has a single writer for Live and a serialized publisher for
// completed samples. Collection by consumers is a single atomic load.
type Collector struct {
	Live   Statistics
	latest atomic.Pointer[Statistics]
}

func (c *Collector) Read() (Statistics, bool) {
	if c == nil {
		return Statistics{}, false
	}
	if latest := c.latest.Load(); latest != nil {
		return *latest, true
	}
	return Statistics{}, true
}

func (c *Collector) Finish(sample Statistics, started time.Time) {
	sample.PublishDuration = time.Since(started)
	c.latest.Store(&sample)
}

// Seed exposes restored state before the first post-recovery publication.
func (c *Collector) Seed(sample Statistics) { c.latest.Store(&sample) }
