package chronorank

import "github.com/abhijit-dev82/chronorank/internal/instrument"

// Statistics contains aggregate counts sampled at a successful publication.
// Stats has no tenant, key, or other unbounded labels. Set CollectStats when
// constructing a ranker. The zero sample precedes its first publication.
type Statistics = instrument.Statistics

// Stats reads the latest publication statistics and whether collection is enabled.
func (r *MinuteRanker[T]) Stats() (Statistics, bool) { return r.store.Stats() }

// Stats reads the latest publication statistics and whether collection is enabled.
func (e *Engine[T]) Stats() (Statistics, bool) { return e.core.Stats() }
