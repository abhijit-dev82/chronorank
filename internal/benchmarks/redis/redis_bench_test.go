//go:build redisbench

// Run with go test -tags redisbench -run '^$' -bench=. ./internal/benchmarks/redis.
// It starts a disposable Redis process on a private Unix socket (no TCP).
package redis_test

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

const count = 10000
const top = 100

func startRedis(b *testing.B) net.Conn {
	b.Helper()
	dir, err := os.MkdirTemp("", "cr-zset-")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "s")
	cmd := exec.Command("redis-server", "--port", "0", "--unixsocket", socket, "--unixsocketperm", "700", "--dir", dir, "--save", "", "--appendonly", "no")
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		b.Fatal(err)
	}
	exited := make(chan struct{})
	go func() { cmd.Wait(); close(exited) }()
	b.Cleanup(func() { cmd.Process.Signal(os.Interrupt); <-exited })
	until := time.Now().Add(5 * time.Second)
	for time.Now().Before(until) {
		conn, err := net.DialTimeout("unix", socket, time.Second)
		if err == nil {
			b.Cleanup(func() { conn.Close() })
			return conn
		}
		select {
		case <-exited:
			b.Fatalf("Redis exited: %s", log.String())
		case <-time.After(10 * time.Millisecond):
		}
	}
	b.Fatal("Redis startup timed out")
	return nil
}

func BenchmarkAligned(b *testing.B) {
	golden := make([]chronorank.RankEntry[int64], count)
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	for i := range golden {
		golden[i] = chronorank.RankEntry[int64]{Key: "entity-" + strconv.Itoa(i), Score: 4 * int64(1+i%31)}
	}
	b.Run("ChronoRank", func(b *testing.B) {
		e, err := chronorank.New[int64](chronorank.Config{MaxK: top, Now: func() time.Time { return now }, FlushInterval: time.Hour})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { e.Close() })
		events := make([]chronorank.Event[int64], count)
		for j := 0; j < 4; j++ {
			for i, row := range golden {
				events[i] = chronorank.Event[int64]{Key: row.Key, At: now.Add(-time.Hour + time.Duration(j)*15*time.Minute + time.Duration(i)*(15*time.Minute)/count), Score: row.Score / 4}
			}
			if _, err := e.WriteBatch(events); err != nil {
				b.Fatal(err)
			}
		}
		if err := e.Flush(); err != nil {
			b.Fatal(err)
		}
		want := expected(golden)
		end := now.Add(-5 * time.Minute)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := e.Aligned(end, time.Hour)
			if err != nil || got.Len() != top {
				b.Fatal("aligned lookup failed", err)
			}
			for j, entry := range want {
				if got.At(j) != entry {
					b.Fatal("incorrect rank", j)
				}
			}
		}
	})
	b.Run("RedisUnix", func(b *testing.B) {
		conn := startRedis(b)
		reader := bufio.NewReader(conn)
		for base := 0; base < count; base += 100 {
			var query strings.Builder
			query.WriteString("ZADD hour")
			for _, entry := range golden[base : base+100] {
				fmt.Fprintf(&query, " %d %s", -entry.Score, entry.Key)
			}
			query.WriteString("\r\n")
			if _, err := conn.Write([]byte(query.String())); err != nil {
				b.Fatal(err)
			}
			got, err := reader.ReadString('\n')
			if err != nil || got != ":100\r\n" {
				b.Fatal("ZADD failed", got, err)
			}
		}
		want := expected(golden)
		query := []byte("ZRANGE hour 0 99 WITHSCORES\r\n")
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := conn.Write(query); err != nil {
				b.Fatal(err)
			}
			line, err := reader.ReadSlice('\n')
			if err != nil || string(line) != "*200\r\n" {
				b.Fatal("unexpected array", err)
			}
			for j, entry := range want {
				key := bulk(b, reader)
				if string(key) != entry.Key {
					b.Fatal("incorrect member", j)
				}
				score, err := strconv.ParseInt(string(bulk(b, reader)), 10, 64)
				if err != nil || -score != entry.Score {
					b.Fatal("incorrect score", j)
				}
			}
		}
	})
}

func expected(rows []chronorank.RankEntry[int64]) []chronorank.RankEntry[int64] {
	ranked := slices.Clone(rows)
	slices.SortFunc(ranked, func(a, b chronorank.RankEntry[int64]) int {
		if a.Score < b.Score {
			return 1
		}
		if a.Score > b.Score {
			return -1
		}
		return strings.Compare(a.Key, b.Key)
	})
	return ranked[:top]
}

// The fixture contains only printable ASCII keys and integral decimal scores.
func bulk(b *testing.B, r *bufio.Reader) []byte {
	header, err := r.ReadSlice('\n')
	if err != nil || len(header) < 4 || header[0] != '$' {
		b.Fatal("unexpected bulk header", err)
	}
	size, err := strconv.Atoi(string(header[1 : len(header)-2]))
	if err != nil {
		b.Fatal(err)
	}
	value, err := r.ReadSlice('\n')
	if err != nil || len(value) != size+2 {
		b.Fatal("truncated bulk", err)
	}
	return value[:size]
}
