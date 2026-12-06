package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	"github.com/segmentio/kafka-go"
)

type kafkaFeed struct{ broker, topic, format string }

// Read the broker's actual retained range. A stale archive is an error: a
// reset to the oldest available record would silently remove some samples.
func (f kafkaFeed) bounds(ctx context.Context) (bounds, error) {
	dialer := kafka.Dialer{Timeout: 5 * time.Second}
	meta, err := dialer.DialContext(ctx, "tcp", f.broker)
	if err != nil {
		return nil, err
	}
	defer meta.Close()
	if err = meta.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return nil, err
	}
	parts, err := meta.ReadPartitions(f.topic)
	if err != nil {
		return nil, err
	}
	b := bounds{}
	for _, p := range parts {
		if p.Error != nil {
			return nil, p.Error
		}
		c, err := dialer.DialLeader(ctx, "tcp", f.broker, f.topic, p.ID)
		if err != nil {
			return nil, err
		}
		err = c.SetDeadline(time.Now().Add(5 * time.Second))
		var r span
		if err == nil {
			r.first, r.end, err = c.ReadOffsets()
		}
		c.Close()
		if err != nil {
			return nil, err
		}
		b[p.ID] = r
	}
	if len(b) == 0 {
		return nil, fmt.Errorf("no partitions for topic %q", f.topic)
	}
	return b, nil
}

// One explicitly positioned reader per partition. Group commits would be
// independent of the database transaction and cannot recover ranker state.
func (f kafkaFeed) stream(ctx context.Context, next cursors) <-chan delivery {
	out := make(chan delivery)
	var wg sync.WaitGroup
	for p, n := range next {
		wg.Add(1)
		go func(partition int, offset int64) {
			defer wg.Done()
			r := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{f.broker}, Topic: f.topic, Partition: partition, MinBytes: 1, MaxBytes: 4 << 20, MaxWait: 250 * time.Millisecond, OffsetOutOfRangeError: true, ReadLagInterval: -1, IsolationLevel: kafka.ReadCommitted})
			defer r.Close()
			err := r.SetOffset(offset)
			for {
				d := delivery{err: err}
				if d.err == nil {
					var msg kafka.Message
					msg, d.err = r.FetchMessage(ctx)
					if d.err == nil {
						d.msg.partition, d.msg.offset = msg.Partition, msg.Offset
						d.msg.sample, d.err = decodeSample(f.format, msg)
						if d.err != nil {
							d.err = fmt.Errorf("partition %d offset %d: %w", msg.Partition, msg.Offset, d.err)
						}
					}
				}
				select {
				case out <- d:
				case <-ctx.Done():
					return
				}
				if d.err != nil {
					return
				}
			}
		}(p, n)
	}
	go func() { wg.Wait(); close(out) }()
	return out
}

// JSON records carry routing metadata in the body. Binary protobuf records
// carry the same three fields in Kafka headers, leaving the value untouched.
func decodeSample(format string, msg kafka.Message) (sample, error) {
	s := sample{format: format, payload: msg.Value}
	switch format {
	case "json":
		if err := json.Unmarshal(msg.Value, &s); err != nil {
			return sample{}, err
		}
	case "protobuf":
		var seenAt, seenTenant, seenFlow, seenMetadata bool
		for _, h := range msg.Headers {
			switch h.Key {
			case "at":
				if seenAt {
					return sample{}, errors.New("duplicate at header")
				}
				seenAt = true
				at, err := time.Parse(time.RFC3339Nano, string(h.Value))
				if err != nil {
					return sample{}, fmt.Errorf("at header: %w", err)
				}
				s.At = at
			case "tenant":
				if seenTenant {
					return sample{}, errors.New("duplicate tenant header")
				}
				seenTenant, s.Tenant = true, string(h.Value)
			case "flow":
				if seenFlow {
					return sample{}, errors.New("duplicate flow header")
				}
				seenFlow, s.Flow = true, string(h.Value)
			case "metadata":
				if seenMetadata || len(h.Value) == 0 {
					return sample{}, errors.New("duplicate or empty metadata header")
				}
				seenMetadata = true
				m, err := chronorank.ParseMetadata(h.Value)
				if err != nil {
					return sample{}, err
				}
				s.Metadata = m
			}
		}
	default:
		return sample{}, fmt.Errorf("unknown metric format %q", format)
	}
	// Both wire formats specify an absolute instant. Use UTC throughout
	// ingestion and replay, retaining the original bytes for projections.
	s.At = s.At.UTC()
	return s, s.validate()
}
