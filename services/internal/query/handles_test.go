package query

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"google.golang.org/protobuf/proto"
)

func TestHandleTamperingAndDeploymentIsolation(t *testing.T) {
	v := readVector{Start: time.Now().UTC(), End: time.Now().UTC(), Members: []memberPin{{Scope: "x", Revision: "immutable", Epoch: 2, Membership: 3}}}
	token := signVector(v, []byte("one"))
	got, ok := verifyVector(token, []byte("one"))
	if !ok || got.Members[0] != v.Members[0] {
		t.Fatal("round trip", got)
	}
	for _, bad := range []string{"", "v1.", "v1...", token + ".", strings.Replace(token, "v1.", "v1.X", 1)} {
		if _, ok := verifyVector(bad, []byte("one")); ok {
			t.Fatal("accepted altered handle")
		}
	}
	if _, ok := verifyVector(token, []byte("two")); ok {
		t.Fatal("accepted another deployment's vector")
	}
}

// Two real gateway stores share a registry and signer. Each test worker answers
// from the immutable revision's cut, independently of publication/insertion order.
func TestPostgresMultiScopeHandle(t *testing.T) {
	dsn := os.Getenv("CHRONORANK_TEST_DSN")
	if dsn == "" {
		t.Skip("set CHRONORANK_TEST_DSN to test cross-gateway read handles")
	}
	ctx := t.Context()
	var stores [2]*pgStore
	var gateways [2]*Gateway
	for i := range stores {
		s, err := openPGStore(ctx, dsn, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		stores[i] = s
		defer s.close()
		gateways[i] = &Gateway{strict: newStrictGateway(s), now: time.Now, timeout: 5 * time.Second}
		defer gateways[i].channels.close()
	}
	db := stores[0].db
	name := rand.Text()
	scopes := [2]string{"a-vector-" + name, "b-vector-" + name}
	end := time.Now().UTC().Truncate(time.Minute)
	start := end.Add(-time.Minute + time.Millisecond)
	base := func(i int) readcut.Publication {
		return readcut.Publication{Scope: scopes[i], Epoch: 1, Topic: scopes[i], Metric: "score", Offsets: ownership.Cut{0: int64(i + 1)}, Start: end.Add(-15 * time.Minute), End: end, Watermark: end, Expires: end.Add(time.Duration(1+i) * time.Hour)}
	}
	beat := func(i int, r pgReplica, ready bool) {
		t.Helper()
		_, err := stores[0].heartbeat(ctx, &workerv1.HeartbeatRequest{Scope: scopes[i], ShardId: "s1", ReplicaId: r.ID, InstanceId: r.Instance, Endpoint: "grpc://" + r.Endpoint.Address, Ready: ready})
		if err != nil {
			t.Fatal(err)
		}
	}
	var changeEarlierScope atomic.Bool
	replica := func(i int, id string) pgReplica {
		return makeReplica(t, id, func(ctx context.Context, req *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
			if i == 1 && changeEarlierScope.Swap(false) {
				// Scope A already passed its per-scope validation. Only the
				// vector-wide final fence can detect this membership change.
				_, err := stores[0].heartbeat(ctx, &workerv1.HeartbeatRequest{Scope: scopes[0], ShardId: "new-shard", ReplicaId: "r0", InstanceId: "added", Endpoint: "grpc://another:5000", Ready: true})
				if err != nil {
					return nil, err
				}
			}
			p, err := readcut.Load(ctx, db, req.Scope, req.Revision)
			if err != nil {
				return nil, err
			}
			b := &workerv1.TopKResponse{Scope: req.Scope, ShardId: "s1", ReplicaId: id, InstanceId: id + "-boot", MetricId: p.Metric, Revision: p.ID(), OwnershipEpoch: p.Epoch, Start: req.Start, AsOf: req.End, Complete: true}
			if i == 0 && (req.PointKey == nil || req.GetPointKey() == "zero") {
				b.Entries = []*workerv1.RankEntry{{Key: proto.String("zero"), Score: proto.Int64(p.Offsets[0] - 1)}}
			}
			return b, nil
		})
	}
	var primary [2]pgReplica
	var manifests [2]ownership.Manifest
	for i, scope := range scopes {
		m := ownership.Manifest{Scope: scope, Epoch: 1, Topic: scope, Owners: []string{"s1"}}
		manifests[i] = m
		if err := ownership.Stage(ctx, db, m); err != nil {
			t.Fatal(err)
		}
		r := replica(i, "r0")
		primary[i] = r
		beat(i, r, true)
		if err := ownership.Report(ctx, db, m, "s1", r.ID, r.Instance, ownership.Cut{0: 10}); err != nil {
			t.Fatal(err)
		}
		if err := ownership.Activate(ctx, db, scope, 0, 1, ownership.Cut{0: 0}); err != nil {
			t.Fatal(err)
		}
		defer func() {
			for _, table := range []string{"chronorank_ownership.publications", "chronorank_ownership.progress", "chronorank_ownership.epochs", "chronorank_ownership.scopes", "chronorank_registry.shards", "chronorank_registry.scopes"} {
				if _, err := db.Exec("DELETE FROM "+table+" WHERE scope=$1", scope); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	publish := func(p readcut.Publication) string {
		t.Helper()
		id, err := readcut.Publish(ctx, db, p)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	first := publish(base(0))
	lag := base(1)
	lag.Watermark = end.Add(-time.Millisecond)
	publish(lag)
	request := func(g *Gateway, method, path string, data []byte, code int) handleResponse {
		t.Helper()
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest(method, path, bytes.NewReader(data)))
		if w.Code != code {
			t.Errorf("%s: HTTP %d want %d: %s", method, w.Code, code, w.Body.String())
		}
		var out handleResponse
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Error(err)
		}
		if out.Complete != (code == 200) {
			t.Errorf("complete=%v code=%d: %s", out.Complete, code, w.Body.String())
		}
		return out
	}
	resolve := func(names []string, code int) handleResponse {
		t.Helper()
		body, _ := json.Marshal(map[string]any{"scopes": names, "start": start, "end": end})
		return request(gateways[0], "POST", "/v2/handles", body, code)
	}
	if out := resolve(scopes[:], 409); out.Handle != "" || out.Members[0].Status != "covered" || out.Members[1].Status != "behind" {
		t.Fatal(out)
	}
	publish(base(1))
	pair := resolve([]string{scopes[1], scopes[0], scopes[0]}, 200)
	if pair.Handle == "" || len(pair.Members) != 2 || pair.Members[0].Revision != first || pair.Members[0].Scope != scopes[0] || !pair.Expires.Equal(base(0).Expires) || pair.Members[0].Coverage.Metric != "score" {
		t.Fatal(pair)
	}
	if resolve(scopes[:], 200).Handle != pair.Handle {
		t.Fatal("scope set order changed handle")
	}
	read := func(handle, op string, code int) handleResponse {
		opts := url.Values{"handle": {handle}}
		if op == "point" {
			opts.Set("key", "zero")
		}
		return request(gateways[1], "GET", "/v2/handles/"+op+"?"+opts.Encode(), nil, code)
	}
	correction := base(0)
	correction.Offsets[0] = 7
	second := publish(correction)
	// An idempotent retry of the old publisher cannot promote its old cut.
	publish(base(0))
	newPair := resolve(scopes[:], 200)
	if newPair.Handle == pair.Handle || newPair.Members[0].Revision != second || newPair.Members[1].Revision != pair.Members[1].Revision {
		t.Fatal("late correction did not change only member A")
	}
	check := func(out handleResponse, want int64, point bool) {
		t.Helper()
		if len(out.Members) != 2 {
			t.Errorf("got %d members", len(out.Members))
			return
		}
		a, b := out.Members[0].Result, out.Members[1].Result
		if a == nil || b == nil || len(a.Entries) != 1 || a.Entries[0].Score != want || len(b.Entries) != 0 || !a.Start.Equal(start) || !a.AsOf.Equal(end) {
			t.Errorf("covered answers: %+v %+v", a, b)
			return
		}
		if point && (a.Found == nil || !*a.Found || b.Found == nil || *b.Found) {
			t.Errorf("covered zero/absent: %+v %+v", a, b)
		}
	}
	check(read(newPair.Handle, "top", 200), 6, false)
	// Replace a process without changing logical membership.
	other := replica(0, "r1")
	beat(0, other, true)
	if err := ownership.Report(ctx, db, manifests[0], "s1", other.ID, other.Instance, ownership.Cut{0: 10}); err != nil {
		t.Fatal(err)
	}
	beat(0, primary[0], false)
	var wg sync.WaitGroup
	for _, op := range []string{"top", "point", "top", "point"} {
		wg.Add(1)
		go func() { defer wg.Done(); check(read(pair.Handle, op, 200), 0, op == "point") }()
	}
	wg.Wait()
	beat(1, primary[1], false)
	if out := resolve(scopes[:], 503); out.Members[1].Status != "unavailable" || out.Handle != "" {
		t.Fatal(out)
	}
	if out := read(pair.Handle, "top", 503); out.Members[1].Result != nil || out.Members[0].Status != "covered" {
		t.Fatal(out)
	}
	beat(1, primary[1], true)
	changeEarlierScope.Store(true)
	if out := read(pair.Handle, "point", 503); out.Members[0].Status != "unavailable" || out.Members[0].Result != nil || out.Members[1].Status != "covered" {
		t.Fatal(out)
	}
	if out := read(pair.Handle, "top", 503); out.Members[0].Status != "unavailable" || out.Members[0].Result != nil {
		t.Fatal(out)
	}
	gateways[1].now = func() time.Time { return base(0).Expires }
	if out := read(pair.Handle, "top", 410); out.Members[0].Status != "expired" || out.Members[1].Status != "handle_expired" {
		t.Fatal(out)
	}
}
