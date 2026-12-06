package chronorank

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"
)

func TestMinuteCheckpointRecovery(t *testing.T) {
	for _, mode := range []Mode{Sum, Max} {
		start := time.Unix(0, 0).UTC()
		at := func(i int) time.Time { return start.Add(time.Duration(i) * time.Minute) }
		r := newTestMinutes[int64](t, MinuteConfig{Retention: 3 * time.Minute, Windows: []time.Duration{time.Minute, 3 * time.Minute}, MaxK: 2, Mode: mode, CollectStats: true})
		attr, err := ParseMetadata([]byte(`{"id":"x"}`))
		if err != nil {
			t.Fatal(err)
		}
		ev := func(m int, k string, v int64) WindowEvent[int64] {
			e := WindowEvent[int64]{At: at(m), Group: "g", Key: k, Score: v}
			if k == "a" {
				e.Metadata = attr
			}
			return e
		}
		minuteWrite(t, r, ev(0, "gone", 20), ev(1, "a", 8), ev(2, "b", 3))
		if err := r.PublishWithWatermark(at(3), at(2)); err != nil {
			t.Fatal(err)
		}
		minuteWrite(t, r, ev(1, "a", 7), ev(3, "open", 1), ev(4, "new-head", 10))
		position := []byte{0xff, 1, 0x16}
		cp := r.Checkpoint(position)
		position[0] = 0
		// Modify the writer after capture and before it reaches storage.
		suffix := []WindowEvent[int64]{ev(3, "open", 9), ev(2, "b", 18), ev(4, "a", 10)}
		minuteWrite(t, r, suffix...)
		var buf bytes.Buffer
		n, err := cp.WriteTo(&buf)
		if err != nil || n != int64(buf.Len()) {
			t.Fatal(n, err)
		}
		s, token, err := RestoreMinuteRanker[int64](&buf)
		if err != nil || !bytes.Equal(token, []byte{0xff, 1, 0x16}) {
			t.Fatal(token, err)
		}
		compare := func() {
			t.Helper()
			a, b := r.View(), s.View()
			am, ak := a.Watermark()
			bm, bk := b.Watermark()
			if a.Revision() != b.Revision() || a.AsOf() != b.AsOf() || am != bm || ak != bk {
				t.Fatal("different restored coverage")
			}
			for _, w := range []time.Duration{time.Minute, 2 * time.Minute, 3 * time.Minute} {
				from, to := a.AsOf().Add(-w), a.AsOf()
				x, e1 := a.Range("g", from, to)
				y, e2 := b.Range("g", from, to)
				if e1 != nil || e2 != nil || !slices.Equal(x.Entries(), y.Entries()) {
					t.Fatalf("%v: %v != %v, %v %v", mode, x.Entries(), y.Entries(), e1, e2)
				}
				for _, key := range []string{"a", "b", "open", "new-head", "gone", "absent"} {
					i, p, err := a.Lookup("g", key, from, to)
					j, q, err2 := b.Lookup("g", key, from, to)
					if i != j || p != q || err != nil || err2 != nil {
						t.Fatalf("%q: %v != %v", key, i, j)
					}
				}
			}
		}
		compare() // Unpublished and even expired-from-writer keys stay private.
		if err := s.Publish(at(3)); !errors.Is(err, ErrExpired) {
			t.Fatal(err)
		}
		minuteWrite(t, s, suffix...)
		for i := 4; i < 10; i++ {
			minutePublish(t, r, at(i))
			minutePublish(t, s, at(i))
			compare()
		}
	}
}

type stoppedWriter struct{}

func (stoppedWriter) Write(p []byte) (int, error) { return 0, context.Canceled }

func TestMinuteCheckpointValidation(t *testing.T) {
	r := newTestMinutes[float64](t, MinuteConfig{})
	minuteWrite(t, r, WindowEvent[float64]{At: time.Unix(0, 0), Group: "\xff", Key: "k", Score: 1.25})
	c := r.Checkpoint(nil)
	if _, err := c.WriteTo(stoppedWriter{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if _, err := c.WriteTo(&b); err != nil {
		t.Fatal(err)
	}
	valid := b.Bytes()
	if s, _, err := RestoreMinuteRanker[int64](bytes.NewReader(valid)); s != nil || !errors.Is(err, ErrCheckpoint) {
		t.Fatal(err)
	}
	for _, n := range []int{0, 3, len(valid) / 2, len(valid) - 1} {
		if s, _, err := RestoreMinuteRanker[float64](bytes.NewReader(valid[:n])); s != nil || !errors.Is(err, ErrCheckpoint) {
			t.Fatal(n, err)
		}
	}
	bad := slices.Clone(valid)
	bad[len(bad)/2] ^= 0x40
	if _, _, err := RestoreMinuteRanker[float64](bytes.NewReader(bad)); !errors.Is(err, ErrCheckpoint) {
		t.Fatal(err)
	}
	version := slices.Clone(valid)
	version[5] = 255 // unsupported by both the minute and millisecond readers
	if _, _, err := RestoreMinuteRanker[float64](bytes.NewReader(version)); !errors.Is(err, ErrCheckpointVersion) {
		t.Fatal(err)
	}
	s, _, err := RestoreMinuteRanker[float64](bytes.NewReader(valid))
	if err != nil {
		t.Fatal(err)
	}
	end := time.Unix(60, 0).UTC()
	for _, v := range []*MinuteRanker[float64]{r, s} {
		if v.View().Revision() != 0 {
			t.Fatal("unpublished checkpoint exposed data")
		}
		board, err := minutePublish(t, v, end).Range("\xff", end.Add(-time.Minute), end)
		if err != nil || board.Len() != 1 || board.At(0).Score != 1.25 {
			t.Fatal(board, err)
		}
	}
	var empty MinuteCheckpoint[int64]
	if _, err := empty.WriteTo(io.Discard); !errors.Is(err, ErrCheckpoint) {
		t.Fatal(err)
	}
}

// Interrupt after a real partial artifact has been written. While storage is
// blocked, writes and a new publication must still be able to complete.
func TestCheckpointPersistenceAllowsConcurrentPublication(t *testing.T) {
	r := newTestMinutes[int64](t, MinuteConfig{})
	start := time.Unix(0, 0).UTC()
	end := start.Add(time.Minute)
	minuteWrite(t, r, WindowEvent[int64]{At: start, Key: "first", Score: 1})
	held := minutePublish(t, r, end)
	c := r.Checkpoint([]byte("next"))
	reader, writer := io.Pipe()
	result := make(chan error, 1)
	go func() {
		_, err := c.WriteTo(writer)
		_ = writer.CloseWithError(err)
		result <- err
	}()
	defer reader.Close()
	prefix := make([]byte, 17)
	if _, err := io.ReadFull(reader, prefix); err != nil {
		t.Fatal(err)
	}
	published := make(chan error, 1)
	go func() {
		_, err := r.WriteBatch([]WindowEvent[int64]{{At: start, Key: "second", Score: 2}})
		if err == nil {
			err = r.Publish(end)
		}
		published <- err
	}()
	select {
	case err := <-published:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("checkpoint storage blocked live ingestion/publication")
	}
	if err := reader.CloseWithError(context.Canceled); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if s, _, err := RestoreMinuteRanker[int64](bytes.NewReader(prefix)); s != nil || !errors.Is(err, ErrCheckpoint) {
		t.Fatal(err)
	}
	old, _ := held.Top("", 5*time.Minute)
	now, _ := r.View().Top("", 5*time.Minute)
	if old.Len() != 1 || now.Len() != 2 {
		t.Fatal(old.Entries(), now.Entries())
	}
}
