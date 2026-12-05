package chronorank

import (
	"errors"
	"math"
	"sync/atomic"
	"time"
)

// Engine is safe for concurrent use. Construct it with New and call Close
// when finished. An Engine must never be copied.
type Engine[T Score] struct {
	cfg      Config
	current  atomic.Pointer[generation[T]]
	requests chan request[T]
	done     chan struct{}
}

type operation uint8

const (
	opWriteOne operation = iota
	opWriteBatch
	opFlush
	opShutdown
)

type request[T Score] struct {
	op    operation
	event Event[T]
	batch []Event[T]
	reply chan receipt
}

type receipt struct {
	count     int
	err       error
	published <-chan struct{}
}

type publication[T Score] struct {
	next *generation[T]
	done chan struct{}
}

// New starts one writer and one ordered snapshot publisher.
func New[T Score](cfg Config) (*Engine[T], error) {
	if cfg.Retention == 0 {
		cfg.Retention = Horizon
	}
	if cfg.Retention < basePeriod || cfg.Retention > Horizon || cfg.Retention%basePeriod != 0 {
		return nil, errors.New("chronorank: raw retention must be a multiple of 15m, up to 24h")
	}
	if cfg.Mode != Sum && cfg.Mode != Max {
		return nil, errors.New("chronorank: unknown aggregation mode")
	}
	if cfg.MaxK < 0 || cfg.FlushInterval < 0 || cfg.MaxEventsPerBucket < 0 {
		return nil, errors.New("chronorank: limits and flush interval must be nonnegative")
	}
	if cfg.MaxK == 0 {
		cfg.MaxK = 100
	}
	if cfg.FlushInterval == 0 {
		cfg.FlushInterval = 100 * time.Millisecond
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	e := &Engine[T]{cfg: cfg, requests: make(chan request[T]), done: make(chan struct{})}
	now := cfg.Now().UTC()
	layout := newLayout(cfg.Retention)
	e.current.Store(&generation[T]{asOf: now, layout: layout, buckets: make([]*bucketView[T], layout.slots)})
	jobs := make(chan publication[T])
	go e.publish(jobs)
	go e.run(now, jobs)
	return e, nil
}

// Write accepts one finite score with an event time in [now-Retention, now].
func (e *Engine[T]) Write(event Event[T]) error {
	return e.submit(request[T]{op: opWriteOne, event: event}).err
}

// WriteBatch applies events in order using a single processing timestamp.
// On error it returns the number accepted before the rejected event. The
// caller may reuse the slice when WriteBatch returns.
func (e *Engine[T]) WriteBatch(events []Event[T]) (int, error) {
	r := e.submit(request[T]{op: opWriteBatch, batch: events})
	return r.count, r.err
}

// Flush publishes a coherent generation and waits for its atomic swap.
func (e *Engine[T]) Flush() error {
	r := e.submit(request[T]{op: opFlush})
	if r.err == nil {
		<-r.published
	}
	return r.err
}

// Close publishes accepted writes and stops both loops. It is idempotent.
// The final generation remains readable with a fixed AsOf timestamp.
func (e *Engine[T]) Close() error {
	select {
	case e.requests <- request[T]{op: opShutdown}:
	case <-e.done:
	}
	<-e.done
	return nil
}

func (e *Engine[T]) submit(req request[T]) receipt {
	req.reply = make(chan receipt, 1)
	select {
	case e.requests <- req:
		// The writer owns this request and always acknowledges it before exit.
		return <-req.reply
	case <-e.done:
		return receipt{err: ErrClosed}
	}
}

func (e *Engine[T]) publish(jobs <-chan publication[T]) {
	for job := range jobs {
		job.next.rank(e.cfg.MaxK)
		e.current.Store(job.next)
		close(job.done)
	}
	close(e.done)
}

func (e *Engine[T]) run(now time.Time, jobs chan<- publication[T]) {
	ticker := time.NewTicker(e.cfg.FlushInterval)
	defer ticker.Stop()
	defer close(jobs)
	layout := e.current.Load().layout
	slots := state[T]{layout: layout, buckets: make([]writeBucket[T], layout.slots)}
	var inFlight <-chan struct{}
	advance := func() {
		if t := e.cfg.Now().UTC(); t.After(now) {
			now = t
		}
	}
	publish := func() {
		done := make(chan struct{})
		jobs <- publication[T]{next: slots.freeze(now), done: done}
		inFlight = done
	}
	for {
		select {
		case <-ticker.C:
			// Coalesce periodic ticks under load. Explicit flushes still act
			// as barriers, with backpressure when the publisher is busy.
			if inFlight != nil {
				select {
				case <-inFlight:
				default:
					continue
				}
			}
			advance()
			publish()
		case req := <-e.requests:
			advance()
			switch req.op {
			case opShutdown:
				publish()
				return
			case opFlush:
				publish()
				req.reply <- receipt{published: inFlight}
			case opWriteOne:
				err := e.apply(&slots, now, req.event)
				req.reply <- receipt{err: err}
			case opWriteBatch:
				var r receipt
				for _, event := range req.batch {
					r.err = e.apply(&slots, now, event)
					if r.err != nil {
						break
					}
					r.count++
				}
				req.reply <- r
			}
		}
	}
}

func (e *Engine[T]) apply(slots *state[T], now time.Time, event Event[T]) error {
	at := event.At.UTC()
	switch {
	case at.Before(now.Add(-e.cfg.Retention)):
		return ErrExpired
	case at.After(now):
		return ErrFuture
	case math.IsNaN(float64(event.Score)) || math.IsInf(float64(event.Score), 0):
		return ErrScore
	}
	return slots.add(at, event.Key, event.Score, e.cfg.Mode, e.cfg.MaxEventsPerBucket, now)
}
