package chronorank

import (
	"errors"
	"testing"
	"time"
)

// Reuse an identity inside the partially retained oldest base bucket. The two
// lifetimes share a bucket and key, while only one can be in a query's range.
func TestRingMetadataLifetimes(t *testing.T) {
	first, err := ParseMetadata([]byte(`{"port":1}`))
	if err != nil {
		t.Fatal(err)
	}
	second, err := ParseMetadata([]byte(`{"port":2}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []Mode{Sum, Max} {
		start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
		at := start.Add(time.Minute)
		clock := newTestClock(start.Add(4 * time.Minute))
		e := openEngine[float64](t, clock, Config{Retention: 10 * time.Minute, Periods: []time.Duration{5 * time.Minute, 10 * time.Minute}, Mode: mode})
		writeAll(t, e, Event[float64]{At: at, Key: "device", Score: 1.25, Metadata: first})
		mustFlush(t, e)
		held := e.View()
		old := RankEntry[float64]{Key: "device", Score: 1.25, Metadata: first}
		clock.set(at.Add(10 * time.Minute))
		changed := Event[float64]{At: at.Add(time.Second), Key: "device", Score: 2.75, Metadata: second}
		if err := e.Write(changed); !errors.Is(err, ErrMetadataConflict) {
			t.Fatalf("observation exactly at cutoff lost metadata: %v", err)
		}
		clock.set(clock.now().Add(time.Nanosecond))
		writeAll(t, e, changed)
		latest := changed
		latest.At = clock.now().Add(-time.Second)
		writeAll(t, e, latest, changed) // newest first, followed by a late sample
		// Neither a conflicting value nor absent metadata may change scores.
		conflict := latest
		conflict.Metadata = first
		missing := conflict
		missing.Metadata = Metadata{}
		for _, event := range []Event[float64]{conflict, missing} {
			if n, err := e.WriteBatch([]Event[float64]{event}); n != 0 || !errors.Is(err, ErrMetadataConflict) {
				t.Fatalf("conflict accepted %d events, error %v", n, err)
			}
		}
		mustFlush(t, e)
		live, err := e.Rolling(clock.now(), 10*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		want := RankEntry[float64]{Key: latest.Key, Score: latest.Score, Metadata: second}
		if mode == Sum {
			want.Score *= 3
		}
		checkRank(t, live, want)
		for _, period := range []time.Duration{5 * time.Minute, 10 * time.Minute} {
			aligned, err := held.Aligned(at, period)
			if err != nil {
				t.Fatal(err)
			}
			checkRank(t, aligned, old)
		}
		pinned, err := held.Rolling(held.AsOf(), 4*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		checkRank(t, pinned, old)
	}
}

func TestRingMetadataOnPreviouslyUnannotatedKey(t *testing.T) {
	at := time.Unix(600, 0).UTC()
	clock := newTestClock(at)
	e := openEngine[int64](t, clock, Config{Periods: []time.Duration{time.Minute}, Retention: time.Minute})
	writeAll(t, e, Event[int64]{At: at.Add(-time.Nanosecond), Key: "k", Score: 1})
	attrs, err := ParseMetadata([]byte(`{"device":"a"}`))
	if err != nil {
		t.Fatal(err)
	}
	annotated := Event[int64]{At: at, Key: "k", Score: 2, Metadata: attrs}
	if err := e.Write(annotated); !errors.Is(err, ErrMetadataConflict) {
		t.Fatalf("adding metadata to retained key: %v", err)
	}
	clock.set(at.Add(time.Minute))
	writeAll(t, e, annotated)
	mustFlush(t, e)
	got, err := e.Rolling(clock.now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, got, RankEntry[int64]{Key: "k", Score: 2, Metadata: attrs})
}

// A key can win across full base buckets without winning in any one bucket.
// Metadata must remain available even when that key misses each cached Top-K.
func TestRingMetadataBelowBucketTopK(t *testing.T) {
	end := time.Unix(7200, 0).UTC()
	e := openEngine[int64](t, newTestClock(end), Config{Retention: 15 * time.Minute, Periods: []time.Duration{5 * time.Minute}, MaxK: 1})
	attrs, err := ParseMetadata([]byte(`{"device":"leaf"}`))
	if err != nil {
		t.Fatal(err)
	}
	for i, winner := range []string{"one", "two"} {
		at := end.Add(-10*time.Minute + time.Duration(i)*5*time.Minute)
		writeAll(t, e, Event[int64]{At: at, Key: "stable", Score: 4, Metadata: attrs},
			Event[int64]{At: at, Key: winner, Score: 5})
	}
	mustFlush(t, e)
	got, err := e.Rolling(end, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	checkRank(t, got, RankEntry[int64]{Key: "stable", Score: 8, Metadata: attrs})
}
