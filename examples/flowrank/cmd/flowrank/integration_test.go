package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/encoding/protowire"
)

// FLOWRANK_TEST_DSN and FLOWRANK_TEST_BROKER enable a real PostgreSQL/Kafka
// handoff through both concrete adapters. Use the disposable compose stack.
func TestPostgresKafkaIntegration(t *testing.T) {
	dsn, broker := os.Getenv("FLOWRANK_TEST_DSN"), os.Getenv("FLOWRANK_TEST_BROKER")
	if dsn == "" || broker == "" {
		t.Skip("set FLOWRANK_TEST_DSN and FLOWRANK_TEST_BROKER for integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, schema); err != nil {
		t.Fatal(err)
	}
	for _, format := range []string{"json", "protobuf"} {
		t.Run(format, func(t *testing.T) { checkMetricHandoff(t, ctx, db, broker, format) })
	}
}

func checkMetricHandoff(t *testing.T, ctx context.Context, db *sql.DB, broker, format string) {
	byteField, descriptor, name := "bytes", "", ""
	if format == "protobuf" {
		byteField, descriptor, name = "counters.bytes", metricDescriptorFile(t), "telemetry.Metric"
	}
	projection := func(field string) scoreProjection {
		t.Helper()
		p, err := newProjection(format, field, descriptor, name)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	topic := fmt.Sprintf("flowrank-test-%s-%d", format, time.Now().UnixNano())
	k := kafka.Client{Addr: kafka.TCP(broker), Timeout: 10 * time.Second}
	created, err := k.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	if err = created.Errors[topic]; err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = k.DeleteTopics(ctx, &kafka.DeleteTopicsRequest{Topics: []string{topic}}) }()
	writer := kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, RequiredAcks: kafka.RequireAll, BatchTimeout: time.Millisecond}
	defer writer.Close()
	now := time.Now().UTC().Truncate(time.Minute)
	produce := func(m kafka.Message) {
		t.Helper()
		if err := writer.WriteMessages(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	labels, err := chronorank.ParseMetadata([]byte(`{"protocol":"tcp","port":443}`))
	if err != nil {
		t.Fatal(err)
	}
	record := func(at time.Time, tenant string, byteCount, packets int64) kafka.Message {
		if format == "json" {
			return kafka.Message{Value: flowSampleWithMetadata(t, at, tenant, "red", byteCount, packets, labels).payload}
		}
		// telemetry.Metric { counters: { bytes: byteCount, packets: packets } }
		counters := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), uint64(byteCount))
		counters = protowire.AppendVarint(protowire.AppendTag(counters, 2, protowire.VarintType), uint64(packets))
		return kafka.Message{Value: protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), counters), Headers: []kafka.Header{
			{Key: "at", Value: []byte(at.Format(time.RFC3339Nano))},
			{Key: "tenant", Value: []byte(tenant)}, {Key: "flow", Value: []byte("red")},
			{Key: "metadata", Value: labels.Bytes()},
		}}
	}
	feed := kafkaFeed{broker, topic, format}
	a := postgresArchive{db, topic}
	produce(record(now.Add(-3*time.Minute), "alpha", 40, 8))
	start, err := a.initialize(ctx, feed)
	if err != nil {
		t.Fatal(err)
	}
	// Consume first record through the real driver and archive it twice.
	child, done := context.WithCancel(ctx)
	ch := feed.stream(child, start)
	d, ok := <-ch
	done()
	if !ok || d.err != nil {
		t.Fatalf("first Kafka record: channel open=%v, error=%v", ok, d.err)
	}
	if err = a.append(ctx, d.msg); err != nil {
		t.Fatal(err)
	}
	if err = a.append(ctx, d.msg); err != nil {
		t.Fatal(err)
	}
	// Re-running topic bootstrap after writes must preserve the durable position.
	restarted, err := a.initialize(ctx, feed)
	if err != nil || restarted[d.msg.partition] != d.msg.offset+1 {
		t.Fatalf("cursor after reinitialization: %v, %v", restarted, err)
	}
	// Commit another archive row after restore has acquired its snapshot.
	// It must be visible through the Kafka tail exactly once.
	s2 := record(now.Add(-time.Minute), "bravo", 9, 14)
	wrapped := afterSnapshotRow{a, func() error {
		produce(s2)
		s, err := decodeSample(format, s2)
		if err != nil {
			return err
		}
		return a.append(ctx, message{0, 1, s})
	}}
	for _, tc := range []struct {
		restorer      archive
		engine, field string
		alpha, bravo  int64
	}{
		{wrapped, "rings", "counters.packets", 8, 14}, // SQL prefix plus live Kafka tail
		{a, "rings", "counters.packets", 8, 14},       // same result, now entirely from SQL
		{a, "minute", byteField, 40, 9},               // select a different field on restart
	} {
		r := testRanker(t, tc.engine, []time.Duration{5 * time.Minute, 15 * time.Minute, 30 * time.Minute}, func() time.Time { return now })
		run, stop := context.WithCancel(ctx)
		wasReady := false
		err = recoverAndFollow(run, tc.restorer, feed, r, 4*time.Hour, projection(tc.field), func() time.Time { return now }, nil, func() { wasReady = true; stop() })
		if !wasReady {
			t.Fatalf("never caught up: %v", err)
		}
		for group, want := range map[string]int64{"alpha": tc.alpha, "bravo": tc.bravo, "": tc.alpha + tc.bravo} {
			got, err := r.View().Top(group, 30*time.Minute)
			if err != nil || got.Len() != 1 || got.At(0).Score != want || got.At(0).Metadata != labels {
				t.Fatalf("group %q recovered %+v, err %v; want %d", group, got.Entries(), err, want)
			}
		}
		stop()
	}
	if format == "json" {
		// The first 49 bytes are archived. The final 6 exist only on Kafka.
		produce(record(now.Add(-time.Minute), "bravo", 6, 1))
		byteScore, packetScore := projection("bytes"), projection("counters.packets")
		t.Run("two_warm_replicas", func(t *testing.T) {
			checkWarmReplicas(t, ctx, a, feed, byteScore, now, 55)
		})
		// Recreate a pre-projection archive row with only estimated_bytes.
		if _, err := db.ExecContext(ctx, `UPDATE flow_samples SET payload=NULL,payload_format=NULL,estimated_bytes=40
            WHERE topic=$1 AND partition_id=0 AND source_offset=0`, topic); err != nil {
			t.Fatal(err)
		}
		legacySeen := false
		_, err := a.restore(ctx, now.Add(-time.Hour), func(s sample) error {
			if s.Tenant != "alpha" {
				return nil
			}
			legacySeen = true
			if got, err := byteScore.score(s); got != 40 || err != nil {
				t.Fatalf("legacy bytes = %d, %v", got, err)
			}
			if _, err := packetScore.score(s); err == nil {
				t.Error("legacy row supplied a missing packets score")
			}
			return nil
		})
		if !legacySeen || err != nil {
			t.Fatalf("legacy restore: seen=%v error=%v", legacySeen, err)
		}
	}
}

// Exercise the durable side of the handoff even with no live Kafka broker.
func TestPostgresMetadataReplay(t *testing.T) {
	dsn := os.Getenv("FLOWRANK_TEST_DSN")
	if dsn == "" {
		t.Skip("set FLOWRANK_TEST_DSN for PostgreSQL metadata replay")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, schema); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 3, 31, 20, 0, 0, 123456789, time.FixedZone("UTC-04", -4*60*60))
	wantUTC := time.Date(2026, 4, 1, 0, 0, 0, 123456789, time.UTC)
	for _, format := range []string{"json", "protobuf"} {
		t.Run(format, func(t *testing.T) {
			a := postgresArchive{db, fmt.Sprintf("meta-%s-%d", format, time.Now().UnixNano())}
			if _, err := a.initialize(ctx, feedFixture{span: bounds{0: {0, 1}}}); err != nil {
				t.Fatal(err)
			}
			fields := []byte(`{"port":123,"flags":["input","active"]}`)
			v, err := chronorank.ParseMetadata(fields)
			if err != nil {
				t.Fatal(err)
			}
			s := sample{At: at, Tenant: "blue", Flow: "key", format: format, Metadata: v, payload: []byte{8, 1}}
			if format == "json" {
				s.payload = []byte(`{"at":"` + at.Format(time.RFC3339Nano) + `","score":1,"metadata":` + string(fields) + `}`)
			}
			if err := a.append(ctx, message{0, 0, s}); err != nil {
				t.Fatal(err)
			}
			n := 0
			next, err := a.restore(ctx, at.Add(-time.Minute), func(restored sample) error {
				n++
				if restored.At != wantUTC {
					t.Errorf("restored time %v (%v), want %v", restored.At, restored.At.Location(), wantUTC)
				}
				if restored.Metadata != v || !bytes.Equal(s.payload, restored.payload) {
					t.Errorf("restored metadata %s, payload %q", restored.Metadata.Bytes(), restored.payload)
				}
				return nil
			})
			if err != nil || n != 1 || next[0] != 1 {
				t.Fatalf("restore rows=%d, cursors=%v, error=%v", n, next, err)
			}
		})
	}
}

// Keep both replicas live until both have captured the same complete Kafka
// tail. A consumer group dividing the partition between them cannot pass.
func checkWarmReplicas(t *testing.T, ctx context.Context, a archive, feed source, p scoreProjection, now time.Time, want int64) {
	t.Helper()
	clock := func() time.Time { return now }
	replicas := []workerRanker{
		testRanker(t, "minute", nil, clock),
		testRanker(t, "minute", nil, clock),
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	ready := make(chan struct{}, len(replicas))
	done := make(chan error, len(replicas))
	for _, replica := range replicas {
		workers.Go(func() {
			done <- recoverAndFollow(ctx, a, feed, replica, 4*time.Hour, p, clock, nil, func() { ready <- struct{}{} })
		})
	}
	for range replicas {
		select {
		case <-ready:
		case err := <-done:
			t.Fatalf("warm replica stopped before both caught up: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	for i, replica := range replicas {
		board, err := replica.View().Top("", 15*time.Minute)
		if err != nil || board.Len() != 1 || board.At(0).Key != "red" || board.At(0).Score != want {
			t.Fatalf("replica %d: board %v, error %v, want red=%d", i, board.Entries(), err, want)
		}
	}
}

type afterSnapshotRow struct {
	archive
	after func() error
}

func (a afterSnapshotRow) restore(ctx context.Context, cut time.Time, apply func(sample) error) (cursors, error) {
	return a.archive.restore(ctx, cut, func(s sample) error {
		if a.after != nil {
			if err := a.after(); err != nil {
				return err
			}
			a.after = nil
		}
		return apply(s)
	})
}
