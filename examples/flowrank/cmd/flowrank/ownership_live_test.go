package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Exercise the real broker partitioner, archiver, SQL/live recovery and
// revision lookup together. Registration leases are fixture data; gateway
// transport, heartbeat and failover have separate integration tests.
func TestManagedKafkaPostgresCertifiedRanking(t *testing.T) {
	dsn, broker := os.Getenv("FLOWRANK_TEST_DSN"), os.Getenv("FLOWRANK_TEST_BROKER")
	if dsn == "" || broker == "" {
		t.Skip("set FLOWRANK_TEST_DSN and FLOWRANK_TEST_BROKER")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	check(err)
	defer db.Close()
	topic := "managed-" + rand.Text()
	m := ownership.Manifest{Scope: topic, Epoch: 1, Topic: topic, Owners: []string{"a", "b"}}
	k := kafka.Client{Addr: kafka.TCP(broker), Timeout: 10 * time.Second}
	create, err := k.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{{Topic: topic, NumPartitions: 2, ReplicationFactor: 1}}})
	check(err)
	check(create.Errors[topic])
	defer func() { _, _ = k.DeleteTopics(ctx, &kafka.DeleteTopicsRequest{Topics: []string{topic}}) }()
	_, err = db.ExecContext(ctx, schema)
	check(err)
	check(ownership.Init(ctx, db))
	// Use the deployed registry schema even when this test runs on a fresh DB.
	leases, err := os.ReadFile("../../../../services/internal/query/pg_store.sql")
	check(err)
	_, err = db.ExecContext(ctx, string(leases))
	check(err)
	_, err = db.ExecContext(ctx, readcut.Schema)
	check(err)
	check(ownership.Stage(ctx, db, m))
	defer func() {
		for _, table := range []string{"chronorank_ownership.publications", "chronorank_ownership.progress", "chronorank_ownership.epochs", "chronorank_ownership.scopes", "chronorank_registry.shards", "chronorank_registry.scopes"} {
			_, _ = db.Exec("DELETE FROM "+table+" WHERE scope=$1", topic)
		}
		_, _ = db.Exec("DELETE FROM flow_samples WHERE topic=$1", topic)
		_, _ = db.Exec("DELETE FROM flow_archive_cursors WHERE topic=$1", topic)
	}()
	writer := kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, RequiredAcks: kafka.RequireAll, BatchTimeout: time.Millisecond,
		Balancer: kafka.BalancerFunc(func(record kafka.Message, _ ...int) int { return m.Partition(string(record.Key)) })}
	defer writer.Close()
	end := time.Now().UTC().Truncate(time.Minute)
	p := jsonProjection(t, "bytes")
	msg := func(tenant, key string, score int64) kafka.Message {
		s := flowSample(t, end.Add(-time.Minute), tenant, key, score, 1)
		return kafka.Message{Key: []byte(key), Value: s.payload}
	}
	a := postgresArchive{db, topic}
	feed := kafkaFeed{broker, topic, "json"}
	validate := &workerOwnership{manifest: m}
	archiveFence := func() {
		t.Helper()
		fenced := errors.New("reached archive fence")
		if err := a.follow(ctx, feed, validate, func() error { return fenced }); !errors.Is(err, fenced) {
			t.Fatalf("archiving: %v", err)
		}
	}
	check(writer.WriteMessages(ctx, msg("t1", "x", 6)))
	archiveFence()
	below := "below-cutoff"
	tail := []kafka.Message{msg("t2", "x", 6), msg("t1", "left", 10), msg("t2", "right", 10), msg("t1", below, 0)}
	// Push the requested point below the worker's retained Top-100 board.
	for i, added := 0, 0; added < 102; i++ {
		key := fmt.Sprintf("candidate-%d", i)
		if m.Partition(key) == m.Partition(below) {
			tail = append(tail, msg("t2", key, 1))
			added++
		}
	}
	check(writer.WriteMessages(ctx, tail...))
	b, err := feed.bounds(ctx)
	check(err)
	if b[0].end == 0 || b[1].end == 0 {
		t.Fatalf("workload did not exercise both physical partitions: %v", b)
	}
	cut := ownership.Cut{0: b[0].end, 1: b[1].end}
	_, err = db.ExecContext(ctx, "INSERT INTO chronorank_registry.scopes VALUES($1,1)", topic)
	check(err)
	workers := map[string]*rankingWorker{}
	for _, shard := range m.Owners {
		id := workerIdentity{scope: topic, shardID: shard, replicaID: "warm", instanceID: "worker-" + shard}
		binding, err := bindOwnership(ctx, dsn, id, topic, 1, true)
		check(err)
		defer binding.db.Close()
		clock := func() time.Time { return end }
		r := testRanker(t, "minute", nil, clock)
		run, stop := context.WithCancel(ctx)
		ready := new(atomic.Bool)
		err = recoverAndFollowOwned(run, a, feed, r, 4*time.Hour, p, clock, nil, func() { ready.Store(true); stop() }, binding)
		stop()
		if !errors.Is(err, context.Canceled) || !ready.Load() {
			t.Fatalf("managed recovery shard %s: %v", shard, err)
		}
		_, err = db.ExecContext(ctx, "INSERT INTO chronorank_registry.shards VALUES($1,$2)", topic, shard)
		check(err)
		_, err = db.ExecContext(ctx, `INSERT INTO chronorank_registry.replicas(scope,shard_id,replica_id,instance_id,endpoint_key,address,use_tls,ready,expires_at)
		VALUES($1,$2,$3,$4,$2,$2,false,true,now()+interval '5 minutes')`, topic, shard, id.replicaID, id.instanceID)
		check(err)
		workers[shard] = &rankingWorker{workerIdentity: id, rank: r, ready: ready, metricID: p.id, strict: newStrictArchive(binding, a, 4*time.Hour, p)}
	}
	check(ownership.Activate(ctx, db, topic, 0, 1, cut))
	cert := readcut.Publication{Scope: topic, Epoch: 1, Topic: topic, Metric: p.id, Offsets: cut, Start: end.Add(-15 * time.Minute), End: end, Watermark: end, Expires: end.Add(time.Hour)}
	revision, err := readcut.Publish(ctx, db, cert)
	check(err)
	req := &workerv1.TopKRequest{Scope: topic, End: timestamppb.New(end), K: 1, WindowMinutes: 5, Revision: revision, OwnershipEpoch: 1}
	if _, err = workers["a"].TopK(ctx, req); err == nil {
		t.Fatal("served a publication while the SQL archive lagged the certified cut")
	}
	archiveFence()
	var boards [][]chronorank.RankEntry[int64]
	for _, id := range m.Owners {
		resp, err := workers[id].TopK(ctx, req)
		check(err)
		if !resp.Complete || resp.Revision != revision || len(resp.Entries) != 1 {
			t.Fatalf("incomplete shard board: %v", resp)
		}
		e := resp.Entries[0]
		boards = append(boards, []chronorank.RankEntry[int64]{{Key: e.GetKey(), Score: e.GetScore()}})
	}
	got := chronorank.MergeTopK(boards, 1)
	if len(got) != 1 || got[0].Key != "x" || got[0].Score != 12 {
		t.Fatalf("managed top-1: %v", got)
	}
	req.PointKey = &below
	point, err := workers[m.Owner("", below)].TopK(ctx, req)
	check(err)
	if !point.Complete || point.Revision != revision || len(point.Entries) != 1 || point.Entries[0].GetKey() != below || point.Entries[0].GetScore() != 0 {
		t.Fatalf("managed point: %v", point)
	}
}
