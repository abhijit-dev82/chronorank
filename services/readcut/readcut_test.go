package readcut

import (
	"errors"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/services/ownership"
)

func TestCertificateBindsSourceAndProjection(t *testing.T) {
	m := ownership.Manifest{Scope: "fabric", Epoch: 3, Topic: "metrics", Owners: []string{"s0", "s1"}}
	end := time.Now().UTC().Truncate(time.Minute)
	p := Publication{Scope: m.Scope, Epoch: m.Epoch, Topic: m.Topic, Metric: "field-a", Offsets: ownership.Cut{0: 0, 1: 5}, Start: end.Add(-time.Hour), End: end, Watermark: end, Expires: end.Add(time.Hour)}
	if err := p.Validate(m); err != nil {
		t.Fatal(err)
	}
	want := p.ID()
	other := p
	other.Offsets = ownership.Cut{1: 5, 0: 0}
	other.End = p.End.In(time.FixedZone("plus", 3600))
	if other.ID() != want {
		t.Fatal("timezone or map order changed token")
	}
	other.Metric = "field-b"
	if other.ID() == want {
		t.Fatal("different projections share token")
	}
	other = p
	other.Offsets = ownership.Cut{0: 0, 1: 6}
	if other.ID() == want {
		t.Fatal("different source positions share token")
	}
	other.Offsets = ownership.Cut{0: 1, 2: 6}
	if other.Validate(m) == nil {
		t.Fatal("wrong partition accepted")
	}
	if expiry, err := Expiry(want); err != nil || !expiry.Equal(p.Expires) {
		t.Fatal(expiry, err)
	}
	if !errors.Is(p.Covers(p.Start.Add(-time.Minute), end), ErrExpired) {
		t.Fatal("missing expiry")
	}
	p.Watermark = end.Add(-time.Minute)
	if !errors.Is(p.Covers(p.Start, end), ErrIncomplete) {
		t.Fatal("lagging watermark called complete")
	}
}
