package minute

import (
	"time"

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
	extra map[string]int
	top   S
	dirty bool
}

func (w *window[T, S]) group(name string) *group[T, S] {
	g := w.groups[name]
	if g == nil {
		g = &group[T, S]{scores: make(map[string]T)}
		w.groups[name] = g
	}
	return g
}

func (g *group[T, S]) add(key string, score T, newBucket bool) {
	prev, present := g.scores[key]
	if present && newBucket {
		if g.extra == nil {
			g.extra = make(map[string]int)
		}
		g.extra[key]++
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
