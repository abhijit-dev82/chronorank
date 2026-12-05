// Command rankquery serves HTTP Top-K queries by calling the configured gRPC
// workers for the requested scope.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/abhijit-dev82/chronorank/services/internal/query"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8090", "HTTP listen address")
	routesFile := flag.String("routes", "", "JSON file mapping each scope to gRPC worker endpoints")
	timeout := flag.Duration("timeout", 2*time.Second, "overall worker query deadline")
	flag.Parse()
	if *routesFile == "" || flag.NArg() != 0 {
		log.Fatal("specify -routes <file> and optional -listen and -timeout")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *listen, *routesFile, *timeout); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, address, routesFile string, timeout time.Duration) error {
	g, err := query.New(routesFile, timeout)
	if err != nil {
		return err
	}
	defer g.Close()

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	server := http.Server{
		Handler: g, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: timeout + 5*time.Second,
		IdleTimeout: time.Minute, MaxHeaderBytes: 32 << 10,
	}
	log.Printf("ranking HTTP query gateway listening on %s", listener.Addr())
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return fmt.Errorf("stop HTTP gateway: %w", err)
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
