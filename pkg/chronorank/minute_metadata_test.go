package chronorank

import (
	"errors"
	"testing"
	"time"
)

func TestMinuteKeyMetadataLifetime(t *testing.T) {
	before, err := ParseMetadata([]byte(`{"device":"leaf-1"}`))
	if err != nil {
		t.Fatal(err)
	}
	after, err := ParseMetadata([]byte(`{"device":"leaf-2"}`))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(-600, 0)
	const width = 2 * time.Minute
	for _, mode := range []Mode{Sum, Max} {
		r := newTestMinutes[int64](t, MinuteConfig{Mode: mode, Retention: width, Windows: []time.Duration{width}})
		key := WindowEvent[int64]{At: start, Group: "a", Key: "x", Score: 3, Metadata: before}
		other := key
		other.Group, other.Metadata = "b", after
		minuteWrite(t, r, key, other)
		pinned := minutePublish(t, r, start.Add(time.Minute))
		want := RankEntry[int64]{Key: "x", Score: 3, Metadata: before}
		minuteExpect(t, pinned, "a", width, want)
		minuteExpect(t, pinned, "b", width, RankEntry[int64]{Key: "x", Score: 3, Metadata: after})

		// Include a late contribution, then reject a conflicting future one.
		// The accepted prefix changes the score but the rejection cannot
		// advance the head or leak its attributes into a publication.
		late := key
		late.At, late.Score = start.Add(-time.Minute), 5
		conflict := key
		conflict.At, conflict.Metadata = start.Add(width), after
		n, err := r.WriteBatch([]WindowEvent[int64]{late, conflict, late})
		if n != 1 || !errors.Is(err, ErrMetadataConflict) {
			t.Fatalf("accepted %d before metadata conflict: %v", n, err)
		}
		corrected := want
		corrected.Score = 8
		if mode == Max {
			corrected.Score = 5
		}
		minuteExpect(t, minutePublish(t, r, pinned.AsOf()), "a", width, corrected)

		// Jump directly to a new lifetime for the same key. The old bucket
		// eviction must preserve the current record, whatever the visit order.
		key.At, key.Metadata = start.Add(3*time.Minute), after
		minuteWrite(t, r, key)
		minuteExpect(t, minutePublish(t, r, key.At.Add(time.Minute)), "a", width,
			RankEntry[int64]{Key: "x", Score: 3, Metadata: after})
		minuteExpect(t, pinned, "a", width, want)
	}
}

func TestMinuteMetadataPresenceAndPromotion(t *testing.T) {
	meta, err := ParseMetadata([]byte(`{"port":12}`))
	if err != nil {
		t.Fatal(err)
	}
	end := time.Unix(120, 0)
	r := newTestMinutes[float64](t, MinuteConfig{Retention: time.Minute, MaxK: 1})
	plain := WindowEvent[float64]{At: end.Add(-1), Key: "plain", Score: 10}
	minuteWrite(t, r, plain)
	conflict := plain
	conflict.Metadata = meta
	if n, err := r.WriteBatch([]WindowEvent[float64]{conflict}); n != 0 || !errors.Is(err, ErrMetadataConflict) {
		t.Fatalf("adding metadata to a live unannotated key: %d, %v", n, err)
	}
	annotated := WindowEvent[float64]{At: plain.At, Key: "annotated", Score: 6, Metadata: meta}
	minuteWrite(t, r, annotated)
	v := minutePublish(t, r, end)
	minuteExpect(t, v, "", time.Minute, RankEntry[float64]{Key: plain.Key, Score: 10})
	conflict = annotated
	conflict.Metadata = Metadata{}
	if n, err := r.WriteBatch([]WindowEvent[float64]{annotated, conflict}); n != 1 || !errors.Is(err, ErrMetadataConflict) {
		t.Fatalf("omitting metadata on a live annotated key: %d, %v", n, err)
	}
	// Top-K pruning must not discard the metadata of a promoted key.
	minuteExpect(t, minutePublish(t, r, end), "", time.Minute,
		RankEntry[float64]{Key: annotated.Key, Score: 12, Metadata: meta})
}
