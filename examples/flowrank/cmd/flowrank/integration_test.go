package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	"github.com/segmentio/kafka-go"
)

// FLOWRANK_TEST_DSN and FLOWRANK_TEST_BROKER enable a real PostgreSQL/Kafka
// handoff through both concrete adapters. Use the disposable compose stack.
func TestPostgresKafkaIntegration(t *testing.T) {
	dsn, broker := os.Getenv("FLOWRANK_TEST_DSN"), os.Getenv("FLOWRANK_TEST_BROKER")
	if dsn == "" || broker == "" {
		t.Skip("set FLOWRANK_TEST_DSN and FLOWRANK_TEST_BROKER for integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, schema); err != nil {
		t.Fatal(err)
	}
	topic := fmt.Sprintf("flowrank-test-%d", time.Now().UnixNano())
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
	produce := func(s sample) {
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		if err = writer.WriteMessages(ctx, kafka.Message{Value: b}); err != nil {
			t.Fatal(err)
		}
	}
	feed := kafkaFeed{broker, topic}
	a := postgresArchive{db, topic}
	s1 := sample{now.Add(-3 * time.Minute), "alpha", "red", 40}
	produce(s1)
	b, err := feed.bounds(ctx)
	if err != nil {
		t.Fatal(err)
	}
	start, err := a.initialize(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	// Consume first record through the real driver and archive it twice.
	child, done := context.WithCancel(ctx)
	ch := feed.stream(child, start)
	d := <-ch
	done()
	if d.err != nil {
		t.Fatal(d.err)
	}
	if err = a.append(ctx, d.msg); err != nil {
		t.Fatal(err)
	}
	if err = a.append(ctx, d.msg); err != nil {
		t.Fatal(err)
	}
	// Commit another archive row after restore has acquired its snapshot.
	// It must be visible through the Kafka tail exactly once.
	s2 := sample{now.Add(-time.Minute), "bravo", "red", 9}
	wrapped := afterSnapshotRow{a, func() error {
		produce(s2)
		return a.append(ctx, message{0, 1, s2})
	}}
	for _, restorer := range []archive{wrapped, a} {
		r, err := chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{})
		if err != nil {
			t.Fatal(err)
		}
		run, stop := context.WithCancel(ctx)
		wasReady := false
		err = recoverAndFollow(run, restorer, feed, r, 4*time.Hour, func() time.Time { return now }, nil, func() { wasReady = true; stop() })
		if !wasReady {
			t.Fatalf("never caught up: %v", err)
		}
		for group, want := range map[string]int64{"alpha": 40, "bravo": 9, "": 49} {
			got, err := r.View().Top(group, 5*time.Minute)
			if err != nil || got.Len() != 1 || got.At(0).Score != want {
				t.Fatalf("group %q recovered %+v, err %v; want %d", group, got.Entries(), err, want)
			}
		}
		stop()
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
