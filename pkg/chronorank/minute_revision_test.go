package chronorank

import (
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestPublicationCoverageAndCorrections(t *testing.T) {
	start := time.Unix(600, 0).UTC()
	end := start.Add(time.Minute)
	r := newTestMinutes[int64](t, MinuteConfig{Retention: 3 * time.Minute})
	if err := r.View().Coverage(start, end); !errors.Is(err, ErrUnpublished) {
		t.Fatal(err)
	}
	first := minutePublish(t, r, end)
	if first.Revision() != 1 || first.Coverage(start, end) != ErrIncomplete {
		t.Fatal("missing first revision or unexpected completeness")
	}
	if again := minutePublish(t, r, end); again.Revision() != first.Revision() {
		t.Fatal("no-op changed revision")
	}
	if err := r.PublishWithWatermark(end, end.In(time.FixedZone("local", 3600))); err != nil {
		t.Fatal(err)
	}
	complete := r.View()
	if wm, ok := complete.Watermark(); !ok || wm != end || complete.Coverage(start, end) != nil || complete.Revision() <= first.Revision() {
		t.Fatal("watermark was not published atomically")
	}
	minuteExpect(t, complete, "empty", 3*time.Minute)
	minuteWrite(t, r, WindowEvent[int64]{At: start, Key: "a", Score: 9})
	corrected := minutePublish(t, r, end)
	if corrected.Revision() <= complete.Revision() || corrected.Coverage(start, end) != nil {
		t.Fatal("missing corrected revision")
	}
	minuteExpect(t, complete, "", 3*time.Minute)
	minuteExpect(t, corrected, "", 3*time.Minute, RankEntry[int64]{Key: "a", Score: 9})
	newEnd := end.Add(time.Minute)
	lagging := minutePublish(t, r, newEnd)
	if lagging.Coverage(start, end) != nil || lagging.Coverage(end, newEnd) != ErrIncomplete {
		t.Fatal("lagging watermark did not distinguish covered interval")
	}
	if err := r.PublishWithWatermark(newEnd, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.View().Watermark(); ok {
		t.Fatal("cleared watermark is known")
	}
}

// Every score and watermark encode the same index. Concurrent readers must
// observe them together even while same-end late corrections are published.
func TestConcurrentMinuteCoverageAndScores(t *testing.T) {
	start := time.Unix(0, 0).UTC()
	end := start.Add(time.Minute)
	r := newTestMinutes[int64](t, MinuteConfig{Retention: time.Minute})
	var readers sync.WaitGroup
	done := make(chan struct{})
	verify := func(v MinuteView[int64]) {
		if v.Revision() == 0 {
			return
		}
		wm, ok := v.Watermark()
		board, err := v.Top("", time.Minute)
		if !ok || err != nil || board.Len() != 1 {
			t.Errorf("incomplete revision %d", v.Revision())
			return
		}
		value := board.At(0).Score
		if !wm.Equal(start.Add(time.Duration(value)*time.Millisecond)) || uint64(value) != v.Revision() {
			t.Errorf("revision %d, watermark %v, score %d", v.Revision(), wm, value)
		}
	}
	for i := 0; i < 3; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-done:
					return
				default:
					verify(r.View())
					runtime.Gosched()
				}
			}
		}()
	}
	defer func() { close(done); readers.Wait() }()
	var held MinuteView[int64]
	for i := 1; i <= 90; i++ {
		minuteWrite(t, r, WindowEvent[int64]{At: start, Key: "k", Score: 1})
		if err := r.PublishWithWatermark(end, start.Add(time.Duration(i)*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			held = r.View()
		}
		verify(r.View())
		runtime.Gosched()
	}
	verify(held)
}

func TestNoOpLateObservationsPreserveRevision(t *testing.T) {
	start, end := time.Unix(0, 0).UTC(), time.Unix(60, 0).UTC()
	for _, mode := range []Mode{Sum, Max} {
		r := newTestMinutes[int64](t, MinuteConfig{Mode: mode})
		minuteWrite(t, r, WindowEvent[int64]{At: start, Score: 1})
		before := minutePublish(t, r, end)
		minuteWrite(t, r, WindowEvent[int64]{At: start, Score: 0})
		if got := minutePublish(t, r, end).Revision(); got != before.Revision() {
			t.Fatalf("mode %d: no-op advanced revision to %d", mode, got)
		}
	}
}
