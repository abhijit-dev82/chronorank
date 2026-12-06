package chronorank

import (
	"bytes"
	"io"
	"strconv"
	"testing"
	"time"
)

// Both shapes ingest 32768 closed observations, 1024 open observations,
// then replay an identical-length suffix from a caller-owned source position.
func BenchmarkMinuteCheckpointRecovery(b *testing.B) {
	for _, churn := range []bool{false, true} {
		name := "recurring"
		if churn {
			name = "churn"
		}
		b.Run(name, func(b *testing.B) {
			r, err := NewMinuteRanker[int64](MinuteConfig{Retention: time.Hour, Windows: []time.Duration{5 * time.Minute, 15 * time.Minute}, MaxK: 10})
			if err != nil {
				b.Fatal(err)
			}
			start := time.Unix(0, 0)
			rows := make([]WindowEvent[int64], 1024)
			prepare := func(m int) {
				for j := range rows {
					id := j % 64
					if churn {
						id = m*len(rows) + j
					}
					rows[j] = WindowEvent[int64]{At: start.Add(time.Duration(m) * time.Minute), Group: strconv.Itoa(j % 8), Key: strconv.Itoa(id), Score: 1}
				}
			}
			advance := func(m int) {
				prepare(m)
				if _, err := r.WriteBatch(rows); err != nil {
					b.Fatal(err)
				}
			}
			for m := 0; m < 32; m++ {
				advance(m)
			}
			if err := r.Publish(start.Add(32 * time.Minute)); err != nil {
				b.Fatal(err)
			}
			advance(32)
			prepare(33)
			pos := []byte("partition-0:33792")
			var buf bytes.Buffer
			if _, err := r.Checkpoint(pos).WriteTo(&buf); err != nil {
				b.Fatal(err)
			}
			bytesOnDisk := float64(buf.Len())
			for _, stage := range []string{"capture", "encode", "restore", "tail-replay"} {
				b.Run(stage, func(b *testing.B) {
					b.ReportAllocs()
					cp := r.Checkpoint(pos)
					b.ResetTimer()
					b.ReportMetric(bytesOnDisk, "checkpoint-bytes")
					b.ReportMetric(1024, "tail-events")
					for i := 0; i < b.N; i++ {
						switch stage {
						case "capture":
							cp = r.Checkpoint(pos)
						case "encode":
							if _, err := cp.WriteTo(io.Discard); err != nil {
								b.Fatal(err)
							}
						case "restore":
							if _, _, err := RestoreMinuteRanker[int64](bytes.NewReader(buf.Bytes())); err != nil {
								b.Fatal(err)
							}
						case "tail-replay":
							b.StopTimer()
							target, _, err := RestoreMinuteRanker[int64](bytes.NewReader(buf.Bytes()))
							if err != nil {
								b.Fatal(err)
							}
							b.StartTimer()
							if _, err := target.WriteBatch(rows); err != nil {
								b.Fatal(err)
							}
						}
					}
				})
			}
		})
	}
}
