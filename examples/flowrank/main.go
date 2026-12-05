// Command flowrank archives normalized samples or serves four-hour rankings.
package main

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/abhijit-dev82/chronorank"
	_ "github.com/lib/pq"
)

//go:embed schema.sql
var schema string

func run(ctx context.Context) error {
	mode := flag.String("mode", "serve", "init, archive, or serve")
	broker := flag.String("broker", "127.0.0.1:9092", "Kafka bootstrap address")
	topic := flag.String("topic", "normalized-flows", "fixed Kafka input topic")
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address")
	retention := flag.Duration("retention", 4*time.Hour, "ranking history (whole minutes)")
	flag.Parse()
	db, err := sql.Open("postgres", os.Getenv("FLOWRANK_DSN"))
	if err != nil {
		return err
	}
	defer db.Close()
	a := postgresArchive{db: db, topic: *topic}
	f := kafkaFeed{broker: *broker, topic: *topic}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	switch *mode {
	case "init":
		_, err := db.ExecContext(ctx, schema)
		return err
	case "archive":
		b, err := f.bounds(ctx)
		if err != nil {
			return err
		}
		next, err := a.initialize(ctx, b)
		if err != nil {
			return err
		}
		return follow(ctx, f, next, func(m message) error { return a.append(ctx, m) }, nil, ticker.C, nil)
	case "serve":
		if *retention == 0 {
			return errors.New("-retention must be a positive whole number of minutes")
		}
		r, err := chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{Retention: *retention, MaxK: 100})
		if err != nil {
			return err
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		var ready atomic.Bool
		mux := http.NewServeMux()
		mux.HandleFunc("GET /top", func(w http.ResponseWriter, req *http.Request) {
			if !ready.Load() {
				http.Error(w, "rebuilding", http.StatusServiceUnavailable)
				return
			}
			width, err := time.ParseDuration(req.URL.Query().Get("window"))
			if err != nil {
				http.Error(w, "invalid window", http.StatusBadRequest)
				return
			}
			view := r.View()
			top, err := view.Top(req.URL.Query().Get("tenant"), width)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(struct {
				AsOf    time.Time                     `json:"as_of"`
				Entries []chronorank.RankEntry[int64] `json:"entries"`
			}{view.AsOf(), top.Entries()})
		})
		server := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		errs := make(chan error, 2)
		go func() { errs <- server.ListenAndServe() }()
		go func() {
			errs <- recoverAndFollow(ctx, a, f, r, *retention, time.Now, ticker.C, func() { ready.Store(true) })
		}()
		err = <-errs
		cancel()
		ready.Store(false)
		_ = server.Close()
		<-errs
		return err
	default:
		return fmt.Errorf("unknown mode %q", *mode)
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
