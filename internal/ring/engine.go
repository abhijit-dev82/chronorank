package ring

import (
	"errors"
	"math"
	"sync/atomic"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/instrument"
	"github.com/abhijit-dev82/chronorank/internal/metadata"
	"github.com/abhijit-dev82/chronorank/internal/score"
)

// Horizon is the default and maximum retention of the raw-event rings.
const Horizon = 24 * time.Hour

// Config controls retention, score aggregation and publication.
type Config struct {
	CollectStats       bool
	Retention          time.Duration
	Periods            []time.Duration
	Mode               score.Mode
	MaxK               int
	FlushInterval      time.Duration
	ManualFlush        bool
	MaxEventsPerBucket int
	Now                func() time.Time
}

// Keeping the original slice element type lets a batch pass through to the
// writer without copying the slice or allocating storage for converted events.
type eventInput[T score.Score] interface {
	~struct {
		At       time.Time
		Key      string
		Score    T
		Metadata metadata.Object
	}
}

// Go 1.22 requires a concrete struct type for field selection on an event.
type eventFields[T score.Score] struct {
	At       time.Time
	Key      string
	Score    T
	Metadata metadata.Object
}

// Engine owns the writer, publisher and current generation. Initialize it once
// before use, and close it after the last write. An Engine must never be copied.
type Engine[T score.Score, E eventInput[T], S any] struct {
	stats    *instrument.Collector
	cfg      Config
	topK     func(map[string]T, int, func(string) metadata.Object) S
	current  atomic.Pointer[generation[T, S]]
	requests chan request[E]
	done     chan struct{}
}

type operation uint8

const (
	opWriteOne operation = iota
	opWriteBatch
	opFlush
	opShutdown
)

type request[E any] struct {
	op    operation
	event E
	batch []E
	reply chan receipt
}

type receipt struct {
	count     int
	err       error
	published <-chan struct{}
}

type publication[T score.Score, S any] struct {
	sample  instrument.Statistics
	started time.Time
	next    *generation[T, S]
	done    chan struct{}
}

// Init starts one writer and one ordered snapshot publisher on a fresh Engine.
func (e *Engine[T, E, S]) Init(cfg Config, topK func(map[string]T, int, func(string) metadata.Object) S) error {
	if cfg.Retention == 0 {
		cfg.Retention = Horizon
	}
	layout, err := newLayout(cfg.Retention, cfg.Periods)
	if err != nil {
		return err
	}
	cfg.Periods = nil // the layout owns the compiled levels
	if cfg.Mode != score.Sum && cfg.Mode != score.Max {
		return errors.New("chronorank: unknown aggregation mode")
	}
	if cfg.MaxK < 0 || cfg.FlushInterval < 0 || cfg.MaxEventsPerBucket < 0 {
		return errors.New("chronorank: limits and flush interval must be nonnegative")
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
	if cfg.CollectStats {
		e.stats = new(instrument.Collector)
	}
	e.cfg = cfg
	e.topK = topK
	e.requests = make(chan request[E])
	e.done = make(chan struct{})
	now := cfg.Now().UTC()
	e.current.Store(&generation[T, S]{asOf: now, layout: layout, buckets: make([]*bucketView[T, S], layout.slots)})
	jobs := make(chan publication[T, S])
	go e.publish(jobs)
	go e.run(now, jobs)
	return nil
}

// Write accepts one finite score with an event time in [now-Retention, now].
func (e *Engine[T, E, S]) Write(event E) error {
	return e.submit(request[E]{op: opWriteOne, event: event}).err
}

// WriteBatch applies events in order using a single processing timestamp.
// On error it returns the number accepted before the rejected event. The
// caller may reuse the slice when WriteBatch returns.
func (e *Engine[T, E, S]) WriteBatch(events []E) (int, error) {
	r := e.submit(request[E]{op: opWriteBatch, batch: events})
	return r.count, r.err
}

// Flush publishes a coherent generation and waits for its atomic swap.
func (e *Engine[T, E, S]) Flush() error {
	r := e.submit(request[E]{op: opFlush})
	if r.err == nil {
		<-r.published
	}
	return r.err
}

// Close publishes accepted writes and stops both loops. It is idempotent.
// The final generation remains readable with a fixed AsOf timestamp.
func (e *Engine[T, E, S]) Close() error {
	select {
	case e.requests <- request[E]{op: opShutdown}:
	case <-e.done:
	}
	<-e.done
	return nil
}

func (e *Engine[T, E, S]) submit(req request[E]) receipt {
	req.reply = make(chan receipt, 1)
	select {
	case e.requests <- req:
		// The writer owns this request and always acknowledges it before exit.
		return <-req.reply
	case <-e.done:
		return receipt{err: score.ErrClosed}
	}
}

func (e *Engine[T, E, S]) publish(jobs <-chan publication[T, S]) {
	for job := range jobs {
		job.next.rank(e.cfg.MaxK, e.topK)
		e.current.Store(job.next)
		if e.stats != nil {
			e.stats.Finish(job.sample, job.started)
		}
		close(job.done)
	}
	close(e.done)
}

func (e *Engine[T, E, S]) run(now time.Time, jobs chan<- publication[T, S]) {
	var ticks <-chan time.Time
	if !e.cfg.ManualFlush {
		ticker := time.NewTicker(e.cfg.FlushInterval)
		defer ticker.Stop()
		ticks = ticker.C
	}
	defer close(jobs)
	layout := e.current.Load().layout
	slots := state[T, S]{stats: e.stats, layout: layout, buckets: make([]writeBucket[T, S], layout.slots)}
	var inFlight <-chan struct{}
	advance := func() {
		if t := e.cfg.Now().UTC(); t.After(now) {
			now = t
		}
	}
	publish := func() {
		done := make(chan struct{})
		job := publication[T, S]{done: done}
		if e.stats != nil {
			job.started = time.Now()
		}
		job.next = slots.freeze(now)
		if e.stats != nil {
			job.sample = slots.sample(now, e.cfg.MaxK)
		}
		jobs <- job
		inFlight = done
	}
	for {
		select {
		case <-ticks:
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
				if e.stats != nil {
					slots.recordWrite(now, eventFields[T](req.event).At, err)
				}
				req.reply <- receipt{err: err}
			case opWriteBatch:
				var r receipt
				for _, event := range req.batch {
					r.err = e.apply(&slots, now, event)
					if e.stats != nil {
						slots.recordWrite(now, eventFields[T](event).At, r.err)
					}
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

func (e *Engine[T, E, S]) apply(slots *state[T, S], now time.Time, input E) error {
	event := eventFields[T](input)
	at := event.At.UTC()
	switch {
	case at.Before(now.Add(-e.cfg.Retention)):
		return score.ErrExpired
	case at.After(now):
		return score.ErrFuture
	case math.IsNaN(float64(event.Score)) || math.IsInf(float64(event.Score), 0):
		return score.ErrScore
	}
	return slots.add(at, event.Key, event.Score, event.Metadata, e.cfg.Mode, e.cfg.MaxEventsPerBucket, now)
}
