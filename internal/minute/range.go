package minute

import (
	"maps"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

// Range ranks full aggregates for the requested group, including keys that
// never appeared in a cached leaderboard. A matching cached board can be
// returned directly from the same immutable publication.
func (v View[T, S]) Range(group string, start, end time.Time) (S, error) {
	if err := v.validateRange(start, end); err != nil {
		var empty S
		return empty, err
	}
	g := v.g
	if end.Equal(g.end) {
		if groups, ok := g.boards[end.Sub(start)]; ok {
			return groups[group], nil
		}
	}
	var totals map[string]T
	var attributes map[string]metadata.Object
	for _, minute := range g.interval(eventMinute(start), eventMinute(end)) {
		b := g.buckets[minute]
		part := b.scores[group]
		if len(part) == 0 {
			continue
		}
		if totals == nil {
			totals = make(map[string]T, len(part))
		}
		for key, value := range part {
			score.Combine(totals, key, value, g.mode)
		}
		if labels := b.labels[group]; len(labels) > 0 {
			if attributes == nil {
				attributes = make(map[string]metadata.Object, len(labels))
			}
			maps.Copy(attributes, labels)
		}
	}
	return g.rank(totals, g.maxK, labelLookup(attributes)), nil
}

// Lookup visits one map entry per occupied minute and never scans another key.
func (v View[T, S]) Lookup(group, key string, start, end time.Time) (T, metadata.Object, bool, error) {
	var value T
	var attr metadata.Object
	if err := v.validateRange(start, end); err != nil {
		return value, attr, false, err
	}
	found := false
	for _, m := range v.g.interval(eventMinute(start), eventMinute(end)) {
		b := v.g.buckets[m]
		part, ok := b.lookup(group, key)
		if !ok {
			continue
		}
		if v.g.mode == score.Sum {
			value += part
		} else if !found || part > value {
			value = part
		}
		if !found {
			attr = b.labels[group][key]
		}
		found = true
	}
	return value, attr, found, nil
}
