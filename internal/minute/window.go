package minute

import (
	"time"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

type window[T score.Score, S any] struct {
	width  time.Duration
	groups map[string]*group[T, S]
}

type group[T score.Score, S any] struct {
	scores map[string]T
	// extra records bucket occurrences beyond the first; most short-lived
	// keys need no entry here. A sum of zero is still an observed key.
	labels map[string]metadata.Object
	extra  map[string]int
	top    S
	dirty  bool
}

func (w *window[T, S]) group(name string) *group[T, S] {
	g := w.groups[name]
	if g == nil {
		g = &group[T, S]{scores: make(map[string]T)}
		w.groups[name] = g
	}
	return g
}

func (g *group[T, S]) add(key string, score T, newBucket bool, attr metadata.Object) {
	prev, present := g.scores[key]
	if present && newBucket {
		if g.extra == nil {
			g.extra = make(map[string]int)
		}
		g.extra[key]++
	}
	if attr != (metadata.Object{}) {
		if g.labels == nil {
			g.labels = make(map[string]metadata.Object)
		}
		g.labels[key] = attr
	}
	g.scores[key] = prev + score
	g.dirty = true
}

func (w *window[T, S]) remove(b bucket[T]) {
	for name, scores := range b {
		g := w.groups[name]
		for key, score := range scores {
			extra := g.extra[key]
			if extra == 0 {
				delete(g.scores, key)
				delete(g.labels, key)
				continue
			}
			g.scores[key] -= score
			if extra == 1 {
				delete(g.extra, key)
			} else {
				g.extra[key] = extra - 1
			}
		}
		if len(g.scores) == 0 {
			delete(w.groups, name)
		}
		g.dirty = true
	}
}

// Rolling totals belong to the publisher. Apply outgoing/entering buckets
// from the two immutable cuts and the absolute replacements in their overlap.
func (w *window[T, S]) refresh(prev, next *generation[T, S], changes map[int64]change[T]) {
	end := eventMinute(next.end)
	start := end - int64(w.width/time.Minute)
	oldEnd := eventMinute(prev.end)
	if prev.buckets == nil || oldEnd <= start {
		clear(w.groups)
		oldEnd = start
	} else {
		oldStart := oldEnd - int64(w.width/time.Minute)
		for _, m := range prev.interval(oldStart, start) {
			w.remove(prev.buckets[m].scores)
		}
		for m, c := range changes {
			if m < start || m >= oldEnd {
				continue
			}
			for name, part := range c.patch.scores {
				g := w.group(name)
				for key, value := range part {
					old, ok := c.base.lookup(name, key)
					g.add(key, value-old, !ok, c.patch.labels[name][key])
				}
			}
		}
	}
	for _, m := range next.interval(oldEnd, end) {
		b := next.buckets[m]
		for name, part := range b.scores {
			g := w.group(name)
			for key, value := range part {
				g.add(key, value, true, b.labels[name][key])
			}
		}
	}
}
