// Command flowrank archives normalized samples or serves four-hour rankings.
package main

import (
	"context"
	"database/sql"
	_ "embed"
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

	"github.com/abhijit-dev82/chronorank/internal/rankapi"
	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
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
		return follow(ctx, f, next, func(m message) error { return a.append(ctx, m) }, nil, nil, nil)
	case "serve":
		if *retention == 0 {
			return errors.New("-retention must be a positive whole number of minutes")
		}
		r, err := chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{Retention: *retention, MaxK: rankapi.MaxK})
		if err != nil {
			return err
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		var ready atomic.Bool
		server := &http.Server{Addr: *listen, Handler: workerHandler(r, &ready), ReadHeaderTimeout: 5 * time.Second}
		errs := make(chan error, 2)
		go func() { errs <- server.ListenAndServe() }()
		go func() {
			errs <- recoverAndFollow(ctx, a, f, r, *retention, time.Now, nil, func() { ready.Store(true) })
		}()
		err = <-errs
		ready.Store(false)
		cancel()
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if server.Shutdown(shutdown) != nil {
			_ = server.Close()
		}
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
