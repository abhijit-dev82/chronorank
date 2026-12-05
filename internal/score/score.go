// Package score holds the aggregation rules and errors shared by both engines.
package score

import "errors"

type Score interface {
	~int64 | ~float64
}

type Mode uint8

const (
	Sum Mode = iota
	Max
)

var (
	ErrClosed     = errors.New("chronorank: engine closed")
	ErrExpired    = errors.New("chronorank: outside retained history")
	ErrFuture     = errors.New("chronorank: timestamp ahead of watermark")
	ErrPeriod     = errors.New("chronorank: unsupported period")
	ErrScore      = errors.New("chronorank: score must be finite")
	ErrBucketFull = errors.New("chronorank: base bucket event limit reached")
)

// Combine folds one contribution into its key. A new MAX key starts with its
// first value so that groups containing only negative values rank correctly.
func Combine[T Score](scores map[string]T, key string, value T, mode Mode) {
	if mode == Sum {
		scores[key] += value
	} else if current, exists := scores[key]; !exists || value > current {
		scores[key] = value
	}
}
