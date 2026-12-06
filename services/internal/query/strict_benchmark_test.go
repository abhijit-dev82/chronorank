package query

import (
	"fmt"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
)

func benchmarkTables() []string {
	return []string{"chronorank_ownership.publications", "chronorank_ownership.progress", "chronorank_ownership.epochs", "chronorank_ownership.scopes", "chronorank_registry.shards", "chronorank_registry.scopes"}
}
func benchmarkAPIs() []string { return []string{"legacy", "strict"} }
func benchCounts(g *Gateway) (int64, int64) {
	return g.strict.queueNanos.Load(), g.strict.registryReads.Load()
}
func prepareBenchmarkAPI(b *testing.B, g *Gateway, scope, api string, end time.Time) (string, string) {
	if api == "legacy" {
		path := "/v1/top?scope=" + scope + "&window=5m"
		return path + "&k=10", path + "&k=100"
	}
	m := ownership.Manifest{Scope: scope, Topic: scope, Epoch: 1, Owners: []string{"0", "1", "2", "3"}}
	db := g.shared.db
	check := func(e error) {
		if e != nil {
			b.Fatal(e)
		}
	}
	ctx := b.Context()
	check(ownership.Stage(ctx, db, m))
	offsets := ownership.Cut{0: 128, 1: 128, 2: 128, 3: 128}
	for _, owner := range m.Owners {
		for _, rep := range []string{"a", "b"} {
			check(ownership.Report(ctx, db, m, owner, rep, owner+rep, offsets))
		}
	}
	check(ownership.Report(ctx, db, m, "0", "c", "0c", offsets)) // It enters routing only when its replacement lease becomes ready.
	check(ownership.Activate(ctx, db, scope, 0, 1, offsets))
	cert := readcut.Publication{Scope: scope, Epoch: 1, Topic: scope, Metric: "bytes", Offsets: offsets, Start: end.Add(-15 * time.Minute), End: end, Watermark: end, Expires: end.Add(time.Hour)}
	id, err := readcut.Publish(ctx, db, cert)
	check(err)
	key := ""
	for i := 0; i < 128; i++ {
		candidate := fmt.Sprintf("0-%03d", i)
		if m.Owner("", candidate) == "0" {
			key = candidate
			break
		}
	}
	base := "?scope=" + scope + "&revision=" + id + "&window=5m"
	return "/v2/top" + base + "&k=10", "/v2/point" + base + "&key=" + key
}
