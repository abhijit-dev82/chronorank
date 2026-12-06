package query

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type benchBoard struct {
	live   *chronorank.MinuteRanker[int64]
	pinned chronorank.Snapshot[int64]
	points map[string]int64
	keys   []string
}

func newBenchBoard(b *testing.B, end time.Time, shard int) *benchBoard {
	live, err := chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{Retention: 15 * time.Minute, MaxK: 100, Windows: []time.Duration{5 * time.Minute}})
	if err != nil {
		b.Fatal(err)
	}
	var batch []chronorank.WindowEvent[int64]
	points := make(map[string]int64)
	var keys []string
	for i := 0; len(keys) < 128; i++ {
		key := fmt.Sprintf("%d-%03d", shard, i)
		h := sha256.Sum256([]byte(key))
		if int(binary.BigEndian.Uint64(h[:8])%4) != shard {
			continue
		}
		v := int64(len(keys))
		keys = append(keys, key)
		points[key] = v
		batch = append(batch, chronorank.WindowEvent[int64]{At: end.Add(-time.Minute), Key: key, Score: v})
	}
	if _, err = live.WriteBatch(batch); err != nil {
		b.Fatal(err)
	}
	if err = live.Publish(end); err != nil {
		b.Fatal(err)
	}
	pinned, err := live.View().Top("", 5*time.Minute)
	if err != nil {
		b.Fatal(err)
	}
	return &benchBoard{live: live, pinned: pinned, points: points, keys: keys}
}

// Reflection keeps this workload runnable against the unmodified v1 protobuf.
// Workers hold a hot certified board and a point index at the pinned cut.
func benchmarkWorker(b *testing.B, g *Gateway, scope, shard, replica string, board *benchBoard, ready bool) (func(bool), func()) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	server := grpc.NewServer()
	workerv1.RegisterRankingWorkerServer(server, &testWorker{top: func(_ context.Context, q *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
		res := &workerv1.TopKResponse{Scope: q.Scope, ShardId: shard, ReplicaId: replica, InstanceId: shard + replica, AsOf: q.End, MetricId: "bytes"}
		rq, rp := q.ProtoReflect(), res.ProtoReflect()
		fields := rq.Descriptor().Fields()
		strict := fields.ByName("revision") != nil && rq.Has(fields.ByName("revision"))
		top := board.pinned
		if strict {
			for _, name := range []protoreflect.Name{"ownership_epoch", "revision"} {
				rp.Set(rp.Descriptor().Fields().ByName(name), rq.Get(fields.ByName(name)))
			}
			rp.Set(rp.Descriptor().Fields().ByName("complete"), protoreflect.ValueOfBool(true))
			if keyField := fields.ByName("point_key"); rq.Has(keyField) {
				key := rq.Get(keyField).String()
				if n, ok := board.points[key]; ok {
					res.Entries = []*workerv1.RankEntry{{Key: &key, Score: &n}}
				}
				return res, nil
			}
		} else {
			top, _ = board.live.View().Top("", 5*time.Minute)
		}
		for i := 0; i < min(top.Len(), int(q.K)); i++ {
			e := top.At(i)
			res.Entries = append(res.Entries, &workerv1.RankEntry{Key: &e.Key, Score: &e.Score})
		}
		return res, nil
	}})
	go server.Serve(l)
	b.Cleanup(server.Stop)
	beat := func(ready bool) {
		_, err := g.shared.heartbeat(context.Background(), &workerv1.HeartbeatRequest{Scope: scope, ShardId: shard, ReplicaId: replica, InstanceId: shard + replica, Endpoint: "grpc://" + l.Addr().String(), Ready: ready})
		if err != nil {
			b.Error(err)
		}
	}
	beat(ready)
	return beat, server.Stop
}

func BenchmarkGatewayClients(b *testing.B) {
	dsn := os.Getenv("CHRONORANK_TEST_DSN")
	if dsn == "" {
		b.Skip("set CHRONORANK_TEST_DSN to run PostgreSQL HTTP/gRPC client benchmark")
	}
	for _, api := range benchmarkAPIs() {
		b.Run(api, func(b *testing.B) {
			ctx := b.Context()
			g, err := NewShared(ctx, dsn, time.Minute, 3*time.Second)
			if err != nil {
				b.Fatal(err)
			}
			defer g.Close()
			end := time.Now().UTC().Truncate(time.Minute)
			clock := time.Now()
			g.now = func() time.Time { return end.Add(time.Since(clock)) }
			scope := "bench-" + rand.Text()
			defer func() {
				for _, table := range benchmarkTables() {
					_, _ = g.shared.db.Exec("DELETE FROM "+table+" WHERE scope=$1", scope)
				}
			}()
			boards := make([]*benchBoard, 4)
			var stop, replace func()
			var primary func(bool)
			for i := range boards {
				boards[i] = newBenchBoard(b, end, i)
				shard := strconv.Itoa(i)
				hb, die := benchmarkWorker(b, g, scope, shard, "a", boards[i], true)
				benchmarkWorker(b, g, scope, shard, "b", boards[i], true)
				if i == 0 {
					primary, stop = hb, die
					newHB, _ := benchmarkWorker(b, g, scope, shard, "c", boards[i], false)
					replace = func() { newHB(true); primary(false); stop() }
				}
			}
			// Constant pinned cut while newer source batches continue to publish.
			path, point := prepareBenchmarkAPI(b, g, scope, api, end)
			srv := httptest.NewServer(g)
			defer srv.Close()
			resp, err := srv.Client().Get(srv.URL + path)
			if err != nil {
				b.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 200 {
				b.Fatal(resp.Status)
			}
			var batches atomic.Int64
			ingestCtx, finish := context.WithCancel(ctx)
			var ingest sync.WaitGroup
			ingest.Add(1)
			go func() {
				defer ingest.Done()
				tick := time.NewTicker(5 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-ingestCtx.Done():
						return
					case <-tick.C:
						for _, board := range boards {
							batch := make([]chronorank.WindowEvent[int64], 16)
							for j := range batch {
								batch[j] = chronorank.WindowEvent[int64]{At: end.Add(-time.Minute), Key: board.keys[j], Score: 1}
							}
							_, _ = board.live.WriteBatch(batch)
							_ = board.live.Publish(end)
						}
						batches.Add(1)
					}
				}
			}()
			times := make([]int64, b.N)
			var next, failed atomic.Int64
			var clients sync.WaitGroup
			beforeQ, beforeR := benchCounts(g)
			b.ResetTimer()
			for range 12 {
				clients.Add(1)
				go func() {
					defer clients.Done()
					for {
						i := int(next.Add(1) - 1)
						if i >= len(times) {
							return
						}
						if i == len(times)/2 {
							replace()
						}
						target := path
						if i%2 == 0 {
							target = point
						}
						at := time.Now()
						resp, err := srv.Client().Get(srv.URL + target)
						if err == nil {
							_, _ = io.Copy(io.Discard, resp.Body)
							resp.Body.Close()
						}
						times[i] = time.Since(at).Nanoseconds()
						if err != nil || resp.StatusCode != 200 {
							failed.Add(1)
						}
					}
				}()
			}
			clients.Wait()
			b.StopTimer()
			finish()
			ingest.Wait()
			afterQ, afterR := benchCounts(g)
			slices.Sort(times)
			b.ReportMetric(float64(times[(len(times)-1)*95/100])/1e6, "p95-ms")
			b.ReportMetric(float64(times[(len(times)-1)*99/100])/1e6, "p99-ms")
			b.ReportMetric(float64(afterQ-beforeQ)/float64(b.N)/1e3, "shard-queue-us/query")
			b.ReportMetric(float64(afterR-beforeR)/float64(b.N), "registry-reads/query")
			b.ReportMetric(float64(failed.Load()), "non200")
			b.ReportMetric(float64(batches.Load())*64, "concurrent-events")
		})
	}
}
