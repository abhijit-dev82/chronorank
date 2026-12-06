package chronorank

import (
	"bytes"
	"fmt"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func TestMinuteStatsRollover(t *testing.T) {
	m := time.Minute
	end := time.Unix(0, 0).UTC()
	for _, mode := range []Mode{Sum, Max} {
		r, err := NewMinuteRanker[int64](MinuteConfig{Retention: 2 * m, Windows: []time.Duration{m, 2 * m}, MaxK: 1, Mode: mode, CollectStats: true})
		if err != nil {
			t.Fatal(err)
		}
		write := func(at time.Time, key string) {
			t.Helper()
			if _, err := r.WriteBatch([]WindowEvent[int64]{{At: at, Group: "A", Key: key, Score: 1}}); err != nil {
				t.Fatal(err)
			}
		}
		write(end, "a")
		write(end, "a")
		write(end, "b")
		write(end.Add(m), "a")
		write(end, "a")
		if err := r.Publish(end.Add(m)); err != nil {
			t.Fatal(err)
		}
		s, enabled := r.Stats()
		if !enabled || s.AsOf != end.Add(m) || s.Accepted != 5 || s.Late != 1 || s.BucketGroups != 2 || s.BucketKeys != 3 || s.CreatedBucketKeys != 3 || s.OccupiedBuckets != 2 || s.PublishedRows != 2 || s.PublishDuration <= 0 {
			t.Fatal(s)
		}
		wantWindowKeys := uint64(4)
		if mode == Max {
			wantWindowKeys = 0
		}
		if s.WindowKeys != wantWindowKeys {
			t.Fatal(s)
		}
		// Both the accepted prefix and the first rejection are counted. Entries
		// after the rejection have never been examined.
		n, err := r.WriteBatch([]WindowEvent[int64]{{At: end, Group: "B", Key: "a"}, {At: end.Add(-3 * m)}, {At: end}})
		if n != 1 || err != ErrExpired {
			t.Fatal(n, err)
		}
		if err := r.Publish(end.Add(3 * m)); err != nil {
			t.Fatal(err)
		}
		s, _ = r.Stats()
		if s.BucketKeys != 1 || s.OccupiedBuckets != 1 || s.CreatedBucketKeys != 4 || s.EvictedBucketKeys != 3 || s.Rejected != 1 || s.PublishedRows != 1 || s.Late != 2 || s.Accepted != 6 {
			t.Fatal(s)
		}
		if err := r.Publish(end.Add(4 * m)); err != nil {
			t.Fatal(err)
		}
		s, _ = r.Stats()
		if s.OccupiedBuckets != 0 || s.BucketGroups != 0 || s.PublishedRows != 0 || s.BucketKeys != 0 || s.WindowKeys != 0 || s.EvictedBucketKeys != 4 {
			t.Fatal(s)
		}
	}
}

func TestRawStatsRollover(t *testing.T) {
	start := time.Unix(0, 0).UTC()
	now := start.Add(time.Minute)
	r, err := New[int64](Config{Retention: 2 * time.Minute, Periods: []time.Duration{time.Minute, 2 * time.Minute}, ManualFlush: true, CollectStats: true, MaxK: 1, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	input := []Event[int64]{{At: start, Key: "a"}, {At: start, Key: "a"}, {At: now, Key: "b"}, {At: now.Add(time.Minute)}}
	if n, err := r.WriteBatch(input); n != 3 || err != ErrFuture {
		t.Fatal(n, err)
	}
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	s, ok := r.Stats()
	if !ok || s.Accepted != 3 || s.Late != 2 || s.Rejected != 1 || s.OccupiedBuckets != 3 || s.BucketGroups != 3 || s.BucketKeys != 4 || s.PublishedRows != 3 || s.CreatedBucketKeys != 4 {
		t.Fatal(s)
	}
	now = now.Add(4 * time.Minute)
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	s, _ = r.Stats()
	if s.EvictedBucketKeys != 4 || s.BucketKeys != 0 || s.PublishedRows != 0 || s.OccupiedBuckets != 0 {
		t.Fatal(s)
	}
}

func TestConcurrentStatsCollection(t *testing.T) {
	r, err := NewMinuteRanker[int64](MinuteConfig{CollectStats: true})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(0, 0).UTC()
	done := make(chan struct{})
	collected := make(chan bool)
	go func() {
		var last uint64
		for {
			select {
			case <-done:
				collected <- true
				return
			default:
			}
			s, ok := r.Stats()
			if !ok || s.Accepted < last || s.CreatedBucketKeys != s.EvictedBucketKeys+s.BucketKeys {
				collected <- false
				return
			}
			last = s.Accepted
			runtime.Gosched()
		}
	}()
	for i := 0; i < 300; i++ {
		at := start.Add(time.Duration(i) * time.Minute)
		if _, err := r.WriteBatch([]WindowEvent[int64]{{At: at, Key: "x"}}); err != nil {
			t.Fatal(err)
		}
		if err := r.Publish(at.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	close(done)
	if !<-collected {
		t.Fatal("inconsistent stats")
	}
}

func BenchmarkMinuteStatistics(b *testing.B) {
	for _, tc := range []struct {
		name         string
		enable, read bool
	}{{"disabled", false, false}, {"enabled", true, false}, {"collecting", true, true}} {
		b.Run(tc.name, func(b *testing.B) {
			r, err := NewMinuteRanker[int64](MinuteConfig{Retention: 15 * time.Minute, Windows: []time.Duration{5 * time.Minute, 15 * time.Minute}, MaxK: 10, CollectStats: tc.enable})
			if err != nil {
				b.Fatal(err)
			}
			rows := make([]WindowEvent[int64], 512)
			for i := range rows {
				rows[i] = WindowEvent[int64]{Group: strconv.Itoa(i % 16), Key: fmt.Sprint(i), Score: 1}
			}
			at := time.Unix(0, 0).UTC()
			cycle := func() time.Duration {
				for j := range rows {
					rows[j].At = at
				}
				if _, err := r.WriteBatch(rows); err != nil {
					b.Fatal(err)
				}
				at = at.Add(time.Minute)
				started := time.Now()
				if err := r.Publish(at); err != nil {
					b.Fatal(err)
				}
				return time.Since(started)
			}
			for i := 0; i < 15; i++ {
				cycle()
			}
			stop, done := make(chan struct{}), make(chan struct{})
			if tc.read {
				go func() {
					defer close(done)
					for {
						select {
						case <-stop:
							return
						default:
							r.Stats()
							runtime.Gosched()
						}
					}
				}()
			}
			b.ReportAllocs()
			b.ResetTimer()
			var publishing time.Duration
			for i := 0; i < b.N; i++ {
				publishing += cycle()
			}
			b.StopTimer()
			if tc.read {
				close(stop)
				<-done
			}
			b.ReportMetric(float64(publishing.Nanoseconds())/float64(b.N), "publish-ns/op")
			b.ReportMetric(float64(b.N*len(rows))/b.Elapsed().Seconds(), "events/s")
		})
	}
}

func TestStatsAfterRestore(t *testing.T) {
	now := time.Unix(6000, 0).UTC()
	r, err := NewMinuteRanker[int64](MinuteConfig{Retention: 2 * time.Minute, MaxK: 1, CollectStats: true})
	if err != nil {
		t.Fatal(err)
	}
	write := func(at time.Time, key string) {
		if _, err := r.WriteBatch([]WindowEvent[int64]{{At: at, Group: "g", Key: key, Score: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	write(now, "a")
	if err := r.Publish(now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	write(now, "a")
	write(now, "b")
	write(now.Add(time.Minute), "c")
	var buf bytes.Buffer
	if _, err := r.Checkpoint(nil).WriteTo(&buf); err != nil {
		t.Fatal(err)
	}
	restored, _, err := RestoreMinuteRanker[int64](&buf)
	if err != nil {
		t.Fatal(err)
	}
	s, ok := restored.Stats()
	if !ok || s.BucketKeys != 3 || s.BucketGroups != 2 || s.PublishedRows != 1 || s.WindowKeys != 1 || s.CreatedBucketKeys != 3 || s.Accepted != 0 {
		t.Fatal(s)
	}
	if err := restored.Publish(now.Add(4 * time.Minute)); err != nil {
		t.Fatal(err)
	}
	s, _ = restored.Stats()
	if s.EvictedBucketKeys != 3 || s.BucketKeys != 0 {
		t.Fatal(s)
	}
}

func BenchmarkRawStatistics(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		b.Run(fmt.Sprintf("enabled=%t", enabled), func(b *testing.B) {
			at := time.Unix(0, 0).UTC()
			r, err := New[int64](Config{Retention: 15 * time.Minute, Periods: []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}, MaxK: 10, ManualFlush: true, CollectStats: enabled, Now: func() time.Time { return at }})
			if err != nil {
				b.Fatal(err)
			}
			defer r.Close()
			rows := make([]Event[int64], 512)
			for i := range rows {
				rows[i].Key = strconv.Itoa(i)
				rows[i].Score = 1
			}
			cycle := func() time.Duration {
				at = at.Add(time.Minute)
				for j := range rows {
					rows[j].At = at
				}
				if _, err := r.WriteBatch(rows); err != nil {
					b.Fatal(err)
				}
				start := time.Now()
				if err := r.Flush(); err != nil {
					b.Fatal(err)
				}
				return time.Since(start)
			}
			for i := 0; i < 15; i++ {
				cycle()
			}
			b.ReportAllocs()
			b.ResetTimer()
			var publishing time.Duration
			for i := 0; i < b.N; i++ {
				publishing += cycle()
			}
			b.StopTimer()
			b.ReportMetric(float64(publishing.Nanoseconds())/float64(b.N), "publish-ns/op")
			b.ReportMetric(float64(b.N*len(rows))/b.Elapsed().Seconds(), "events/s")
		})
	}
}
