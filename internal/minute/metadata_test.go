package minute

import (
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
)

func TestMetadataIndexExpiresWithLastBucket(t *testing.T) {
	var r Store[int64, struct{}]
	const width = 2 * time.Minute
	if err := r.Init(Config{Retention: width}, func(map[string]int64, int, func(string) metadata.Object) struct{} {
		return struct{}{}
	}); err != nil {
		t.Fatal(err)
	}
	start := time.Unix(0, 0)
	row := event[int64]{At: start, Group: "plain", Key: "x", Score: 1}
	write := func() {
		t.Helper()
		if n, err := WriteBatch(&r, []event[int64]{row}); n != 1 || err != nil {
			t.Fatalf("WriteBatch: %d %v", n, err)
		}
	}
	write()
	if r.attributes != nil {
		t.Fatal("allocated an index for unannotated keys")
	}
	meta, err := metadata.Parse([]byte(`{"interface":"p1"}`))
	if err != nil {
		t.Fatal(err)
	}
	row.Group, row.Metadata = "annotated", meta
	write()
	row.At = start.Add(time.Minute)
	write()
	row.At = start // late sample must not shorten the retention of the object
	write()
	if err := r.Publish(start.Add(3 * time.Minute)); err != nil {
		t.Fatal(err)
	}
	if entry := r.attributes[row.Group][row.Key]; entry.value != meta {
		t.Fatal("evicted metadata still used by a retained minute")
	}
	if err := r.Publish(start.Add(4 * time.Minute)); err != nil {
		t.Fatal(err)
	}
	if r.attributes != nil {
		t.Fatal("metadata index retained expired groups")
	}
}
