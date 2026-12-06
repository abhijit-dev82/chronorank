package minute

import (
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/internal/metadata"
)

func TestWriterProceedsWhilePublishRanksDetachedCut(t *testing.T) {
	var r Store[int64, map[string]int64]
	ranking, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	err := r.Init(Config{Retention: time.Minute}, func(scores map[string]int64, _ int, _ func(string) metadata.Object) map[string]int64 {
		once.Do(func() { close(ranking); <-resume })
		return maps.Clone(scores)
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(0, 0)
	end := start.Add(time.Minute)
	events := []event[int64]{{At: start, Group: "g", Key: "k", Score: 3}}
	if _, err := WriteBatch(&r, events); err != nil {
		t.Fatal(err)
	}
	published := make(chan error, 1)
	go func() { published <- r.Publish(end) }()
	select {
	case <-ranking:
	case <-time.After(5 * time.Second):
		t.Fatal("publisher did not start ranking")
	}
	written := make(chan error, 1)
	go func() { _, err := WriteBatch(&r, events); written <- err }()
	select {
	case err := <-written:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ranking prevented writer from accepting a late event")
	}
	if !r.View().AsOf().IsZero() {
		t.Fatal("incomplete generation visible")
	}
	unblock()
	if err := <-published; err != nil {
		t.Fatal(err)
	}
	first := r.View()
	if err := r.Publish(end); err != nil {
		t.Fatal(err)
	}
	for i, v := range []View[int64, map[string]int64]{first, r.View()} {
		board, err := v.Top("g", time.Minute)
		if want := int64((i + 1) * 3); err != nil || board["k"] != want {
			t.Fatalf("cut %d: got %v, %v; want %d", i, board, err, want)
		}
	}
}
