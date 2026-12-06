package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"github.com/abhijit-dev82/chronorank/services/registryclient"
)

// Start the shipped gateway as a separate process. The worker is in the
// example module and the gateway is deliberately internal to services.
func intervalGateway(t *testing.T, dsn, token string) (httpURL, registryURL string) {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "rankquery")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "github.com/abhijit-dev82/chronorank/services/cmd/rankquery")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building gateway: %v\n%s", err, out)
	}
	ctx, stop := context.WithCancel(t.Context())
	cmd := exec.CommandContext(ctx, bin, "-listen=127.0.0.1:0", "-registry-listen=127.0.0.1:0", "-registry-backend=postgres", "-lease-ttl=5m", "-timeout=10s")
	cmd.Env = append(os.Environ(), "CHRONORANK_REGISTRY_DSN="+dsn, registryclient.TokenEnv+"="+token)
	logs, err := cmd.StderrPipe()
	if err != nil {
		stop()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		stop()
		t.Fatal(err)
	}
	t.Cleanup(func() { stop(); _ = cmd.Wait() })
	// Read both addresses selected by the kernel, avoiding a port reservation race.
	lines := make(chan string)
	go func() {
		defer close(lines)
		scan := bufio.NewScanner(logs)
		for scan.Scan() {
			select {
			case lines <- scan.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	var last string
	for httpURL == "" || registryURL == "" {
		select {
		case <-timer.C:
			t.Fatalf("gateway failed to start: %s", last)
		case line, ok := <-lines:
			if !ok {
				t.Fatalf("gateway exited: %s", last)
			}
			last = line
			if _, addr, ok := strings.Cut(line, "gRPC worker registry listening on "); ok {
				registryURL = "grpc://" + addr
			}
			if _, addr, ok := strings.Cut(line, "HTTP query gateway listening on "); ok {
				httpURL = "http://" + addr
			}
		}
	}
	return httpURL, registryURL
}

func TestPostgresCertifiedHTTPMillisecondIntervals(t *testing.T) {
	dsn := os.Getenv("FLOWRANK_TEST_DSN")
	if dsn == "" {
		t.Skip("set FLOWRANK_TEST_DSN to exercise the HTTP gateway, gRPC workers and PostgreSQL archive")
	}
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	token := rand.Text()
	gateway, registry := intervalGateway(t, dsn, token)
	conn, err := registryclient.Dial(registry, token)
	must(err)
	defer conn.Close()
	db, err := sql.Open("postgres", dsn)
	must(err)
	defer db.Close()
	_, err = db.ExecContext(ctx, schema)
	must(err)
	topic := "interval-" + rand.Text()
	m := ownership.Manifest{Scope: topic, Epoch: 1, Topic: topic, Owners: []string{"owner"}}
	must(ownership.Stage(ctx, db, m))
	var layout string
	defer func() {
		for _, table := range []string{"chronorank_ownership.publications", "chronorank_ownership.progress", "chronorank_ownership.epochs", "chronorank_ownership.scopes", "chronorank_registry.shards", "chronorank_registry.scopes"} {
			_, _ = db.Exec("DELETE FROM "+table+" WHERE scope=$1", topic)
		}
		_, _ = db.Exec("DELETE FROM flow_samples WHERE topic=$1", topic)
		_, _ = db.Exec("DELETE FROM flow_archive_cursors WHERE topic=$1", topic)
		_, _ = db.Exec("DELETE FROM flow_rank_checkpoints WHERE layout=$1", layout)
	}()
	a := postgresArchive{db: db, topic: topic}
	_, err = a.initialize(ctx, feedFixture{span: bounds{0: {first: 0, end: 0}}})
	must(err)

	base := time.Date(2025, 1, 2, 10, 0, 0, 0, time.UTC)
	start := base.Add(5250 * time.Millisecond)
	end := start.Add(15 * time.Minute)
	type observation struct {
		at    time.Time
		key   string
		score int64
	}
	var events []observation
	var offset int64
	insert := func(at time.Time, key string, score int64) {
		t.Helper()
		must(a.append(ctx, message{partition: 0, offset: offset, sample: flowSample(t, at, "t", key, score, 1)}))
		events = append(events, observation{at, key, score})
		offset++
	}
	insert(start.Add(-time.Millisecond), "leader", 50000)
	insert(start, "leader", 9)
	insert(start.Add(time.Millisecond-time.Nanosecond), "leader", 1)
	insert(start.Add(time.Millisecond), "leader", 3)
	insert(end.Add(-time.Nanosecond), "leader", 8)
	insert(end, "leader", 40000)
	insert(start, "low", 0)
	for i := 0; i < rankapi.MaxK; i++ {
		insert(start.Add(time.Second), fmt.Sprint(i), 2)
	}
	p := jsonProjection(t, "bytes")
	startWorker := func(replica string) func() {
		t.Helper()
		id := workerIdentity{scope: topic, shardID: "owner", replicaID: replica, instanceID: replica}
		certified := newStrictArchive(&workerOwnership{id: id, db: db, manifest: m}, a, time.Hour, p)
		layout = certified.layout
		ready := new(atomic.Bool)
		ready.Store(true)
		server, err := newWorkerServer(nil, ready, p.id, id, "", "", certified)
		must(err)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		must(err)
		go server.Serve(l)
		t.Cleanup(server.Stop)
		must(ownership.Report(ctx, db, m, "owner", replica, replica, ownership.Cut{0: offset}))
		_, err = workerv1.NewShardRegistryClient(conn).Heartbeat(ctx, &workerv1.HeartbeatRequest{
			Scope: topic, ShardId: "owner", ReplicaId: replica, InstanceId: replica, Ready: true, Endpoint: "grpc://" + l.Addr().String(),
		})
		must(err)
		return server.Stop
	}
	stopFirst := startWorker("a")
	startWorker("b")
	must(ownership.Activate(ctx, db, topic, 0, 1, ownership.Cut{0: offset}))
	cert := readcut.Publication{Scope: topic, Epoch: 1, Topic: topic, Metric: p.id, Offsets: ownership.Cut{0: offset},
		Start: base, End: base.Add(16 * time.Minute), Watermark: end, Expires: time.Now().UTC().Truncate(time.Second).Add(time.Hour)}
	original, err := readcut.Publish(ctx, db, cert)
	must(err)

	offsetAt := map[string]int64{original: offset}
	read := func(pin string, lo, hi time.Time, window, key string, status int, wantKey string) {
		t.Helper()
		path := "/v2/top"
		params := url.Values{"scope": {topic}, "revision": {pin}, "group": {"t"},
			"start": {lo.Format(time.RFC3339Nano)}, "end": {hi.Format(time.RFC3339Nano)}}
		if window != "" {
			params.Del("start")
			params.Set("window", window)
		}
		if key == "" {
			params.Set("k", "1")
		} else {
			path = "/v2/point"
			params.Set("key", key)
		}
		req, err := http.NewRequestWithContext(ctx, "GET", gateway+path+"?"+params.Encode(), nil)
		must(err)
		resp, err := http.DefaultClient.Do(req)
		must(err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		must(err)
		if resp.StatusCode != status {
			t.Fatalf("%s [%s,%s) key %q returned %d: %s", path, lo, hi, key, resp.StatusCode, body)
		}
		if status != 200 {
			return
		}
		var b struct {
			rankapi.Board
			Start, End time.Time
			Revision   string
			Complete   bool
			Found      *bool
		}
		must(json.Unmarshal(body, &b))
		if !b.Complete || b.Revision != pin || !b.Start.Equal(lo) || !b.End.Equal(hi) || !b.AsOf.Equal(hi) {
			t.Fatalf("wrong interval or pin: %s", body)
		}
		if key != "" && (b.Found == nil || *b.Found != (wantKey != "")) {
			t.Fatalf("wrong point presence: %s", body)
		}
		// Compare both transports with a direct event-time sum at the pinned
		// exclusive offset, independent of all bucketing and checkpoint code.
		var wantScore int64
		for _, event := range events[:offsetAt[pin]] {
			if event.key == wantKey && !event.at.Before(lo) && event.at.Before(hi) {
				wantScore += event.score
			}
		}
		if (wantKey == "" && len(b.Entries) != 0) || (wantKey != "" && (len(b.Entries) != 1 || b.Entries[0].Key != wantKey || b.Entries[0].Score != wantScore)) {
			t.Fatalf("want %q score %d: %s", wantKey, wantScore, body)
		}
	}

	query := func(pin string, lo, hi time.Time, key string, status int, wantKey string) {
		t.Helper()
		read(pin, lo, hi, "", key, status, wantKey)
	}
	for _, key := range []string{"", "leader"} {
		read(original, base, base.Add(15*time.Minute), "15m", key, 200, "leader")
		query(original, start, end, key, 200, "leader")
		query(original, start, start.Add(time.Millisecond), key, 200, "leader")
		query(original, start.Add(-4*time.Millisecond), start.Add(-2*time.Millisecond), key, 200, "")
		query(original, base.Add(-time.Millisecond), start, key, 410, "")
	}
	query(original, start, end, "low", 200, "low")
	query(original, start, end, "absent", 200, "")

	insert(start, "leader", 100)
	cert.Offsets = ownership.Cut{0: offset}
	later, err := readcut.Publish(ctx, db, cert)
	must(err)
	offsetAt[later] = offset
	query(later, start, end, "", 200, "leader")
	query(original, start, end, "", 200, "leader")
	cert.Watermark = end.Add(-time.Millisecond)
	short, err := readcut.Publish(ctx, db, cert)
	must(err)
	offsetAt[short] = offset
	for _, key := range []string{"", "leader"} {
		query(short, start, end, key, 409, "")
	}
	// Loading a third revision evicts the first from the worker's two-view cache.
	query(short, start, start.Add(time.Millisecond), "leader", 200, "leader")
	query(original, start, end, "leader", 200, "leader")
	stopFirst()
	query(original, start, end, "", 200, "leader")
	query(original, start, start.Add(time.Millisecond), "leader", 200, "leader")
	// Repeat the same successfully queried pin after its actual expiry.
	cert.Expires = time.Now().UTC().Truncate(time.Second).Add(3 * time.Second)
	expiring, err := readcut.Publish(ctx, db, cert)
	must(err)
	offsetAt[expiring] = offset
	query(expiring, start, start.Add(time.Millisecond), "leader", 200, "leader")
	timer := time.NewTimer(time.Until(cert.Expires))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	query(expiring, start, start.Add(time.Millisecond), "leader", 410, "")
}
