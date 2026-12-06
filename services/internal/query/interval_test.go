package query

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/ownership"
	"github.com/abhijit-dev82/chronorank/services/readcut"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestStrictHTTPIntervalValidation(t *testing.T) {
	const start, end = "2026-12-06T10:00:05.250Z", "2026-12-06T10:15:05.250Z"
	g := httptest.NewServer(&Gateway{timeout: time.Second})
	defer g.Close()
	for _, path := range []string{"/v2/top?scope=a&revision=x", "/v2/point?scope=a&revision=x&key=b"} {
		for _, q := range []string{
			"&start=" + start,
			"&end=" + end,
			"&window=15m&start=" + start + "&end=" + end,
			"&start=" + start + "&start=" + start + "&end=" + end,
			"&start=" + start + "&end=" + start,
			"&start=" + end + "&end=" + start,
			"&start=2026-12-06T10:00:05.2500000001Z&end=" + end,
			"&start=" + start + "&end=2026-12-06T10:15:05.2501Z",
			"&start=2026-12-06T1:00:05.2500000001Z&end=" + end,
			"&start=2026-12-06T10:00:05%2B24:00&end=" + end,
			"&window=15m&end=" + end,
			"&window=15m&end=2026-12-06T10:15:00.0000000001Z",
		} {
			checkHTTP(t, g, "GET", path+q, 400)
		}
		// Valid exact and legacy forms reach registry resolution.
		for _, q := range []string{
			"&window=15m", "&window=15m&end=2026-12-06T10:15:00Z",
			"&start=" + start + "&end=" + end,
			"&start=2026-12-06T11:00:05.2%2B01:00&end=" + end,
		} {
			checkHTTP(t, g, "GET", path+q, 503)
		}
	}
}

func TestStrictHTTPMixedPrecisionWorkers(t *testing.T) {
	end := time.Now().UTC().Truncate(time.Minute)
	const scope = "scope"
	f := &fixtureAuthority{m: ownership.Manifest{Scope: scope, Epoch: 1, Topic: "input", Owners: []string{"s1"}}, epoch: 1, rev: 1}
	f.cut = readcut.Publication{Scope: scope, Epoch: 1, Topic: "input", Metric: "json:bytes", Offsets: ownership.Cut{0: 1},
		Start: end.Add(-time.Hour), End: end, Watermark: end, Expires: end.Add(time.Hour)}
	newReplica := func(id, behavior string) pgReplica {
		return makeReplica(t, id, func(_ context.Context, req *workerv1.TopKRequest) (*workerv1.TopKResponse, error) {
			if req.Start == nil || req.WindowMinutes != 0 || req.Revision != f.cut.ID() {
				t.Errorf("precision or revision changed at %s: %v", id, req)
			}
			if behavior == "reject" {
				return nil, status.Error(codes.InvalidArgument, "minute boundary required")
			}
			b := replicaBoard(req, id)
			b.AsOf, b.Revision, b.Complete, b.OwnershipEpoch = req.End, req.Revision, true, 1
			if behavior == "exact" {
				b.Start = req.Start
			}
			return b, nil
		})
	}
	reject, omit, exact := newReplica("old1", "reject"), newReplica("old2", "omit"), newReplica("new", "exact")
	query := "?scope=scope&revision=" + f.cut.ID() + "&start=" + end.Add(-time.Second).Format(time.RFC3339Nano) + "&end=" + end.Format(time.RFC3339Nano)
	for _, tc := range []struct {
		replicas []pgReplica
		want     int
	}{{[]pgReplica{reject, exact}, 200}, {[]pgReplica{omit, exact}, 200}, {[]pgReplica{reject, omit}, 409}} {
		f.shards = []pgShard{{ID: "s1", Replicas: tc.replicas}}
		g := &Gateway{strict: newStrictGateway(f), now: time.Now, timeout: time.Second}
		s := httptest.NewServer(g)
		for _, path := range []string{"/v2/top" + query, "/v2/point" + query + "&key=fox"} {
			body := checkHTTP(t, s, "GET", path, tc.want)
			if tc.want == 409 && !strings.Contains(string(body), "millisecond") {
				t.Errorf("incompatible precision missing from %s", body)
			}
		}
		s.Close()
		g.channels.close()
	}
}
