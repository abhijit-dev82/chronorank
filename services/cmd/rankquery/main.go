// Command rankquery serves HTTP Top-K queries using static or registered gRPC shards.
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
	"github.com/abhijit-dev82/chronorank/services/registryclient"
	"google.golang.org/grpc"
)

type config struct {
	listen, routes, registryListen, backend, state, cert, key string
	timeout, ttl                                              time.Duration
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) >= 2 && os.Args[1] == "retire" {
		if err := retire(ctx, os.Args[2:]); err != nil {
			log.Fatal(err)
		}
		return
	}
	var c config
	flag.StringVar(&c.listen, "listen", "127.0.0.1:8090", "HTTP query listen address")
	flag.StringVar(&c.routes, "routes", "", "static JSON scope routes (alternative to registration)")
	flag.StringVar(&c.registryListen, "registry-listen", "", "enable worker registration at this gRPC listen address")
	flag.StringVar(&c.backend, "registry-backend", "file", "registration backend: file for one gateway, postgres for shared membership")
	flag.StringVar(&c.state, "registry-state", "", "durable membership file for the file backend")
	flag.StringVar(&c.cert, "registry-cert", "", "registry TLS certificate chain (required off loopback)")
	flag.StringVar(&c.key, "registry-key", "", "registry TLS private key")
	flag.DurationVar(&c.ttl, "lease-ttl", 15*time.Second, "worker heartbeat lease lifetime, minimum 3s")
	flag.DurationVar(&c.timeout, "timeout", 2*time.Second, "overall worker query deadline")
	flag.Parse()
	if flag.NArg() != 0 {
		log.Fatal("unexpected arguments; see rankquery -h or rankquery retire -h")
	}
	if err := run(ctx, c); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, c config) error {
	if (c.routes == "") == (c.registryListen == "") {
		return errors.New("specify either -routes or -registry-listen")
	}
	var gateway *query.Gateway
	var registry *grpc.Server
	var registryListener net.Listener
	var err error
	if c.routes != "" {
		if c.state != "" || c.cert != "" || c.key != "" || c.backend != "file" {
			return errors.New("registry options require -registry-listen")
		}
		gateway, err = query.New(c.routes, c.timeout)
	} else {
		if c.ttl < 3*time.Second || c.ttl%time.Millisecond != 0 {
			return errors.New("registration requires a whole-millisecond -lease-ttl of at least 3s")
		}
		switch c.backend {
		case "file":
			if c.state == "" {
				return errors.New("file registration requires -registry-state")
			}
			gateway, err = query.NewDynamic(c.state, c.ttl, c.timeout)
		case "postgres":
			dsn := os.Getenv("CHRONORANK_REGISTRY_DSN")
			if c.state != "" || dsn == "" {
				return errors.New("postgres registration requires CHRONORANK_REGISTRY_DSN and no -registry-state")
			}
			initCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			gateway, err = query.NewShared(initCtx, dsn, c.ttl, c.timeout)
			cancel()
		default:
			return errors.New("-registry-backend must be file or postgres")
		}
	}
	if err != nil {
		return err
	}
	defer gateway.Close()
	if c.registryListen != "" {
		registry, err = registryServer(gateway, os.Getenv(registryclient.TokenEnv), c.cert, c.key)
		if err != nil {
			return err
		}
		registryListener, err = net.Listen("tcp", c.registryListen)
		if err != nil {
			return fmt.Errorf("registry listener: %w", err)
		}
		defer registryListener.Close()
		if c.cert == "" && !registryListener.Addr().(*net.TCPAddr).IP.IsLoopback() {
			return errors.New("a non-loopback registry listener requires -registry-cert and -registry-key")
		}
	}

	listener, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		check, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := gateway.Ready(check); err != nil {
			http.Error(w, "registry unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("/", gateway)
	server := &http.Server{
		Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: c.timeout + 5*time.Second,
		IdleTimeout: time.Minute, MaxHeaderBytes: 32 << 10,
	}
	done := make(chan error, 2)
	running := 1
	if registry != nil {
		log.Printf("gRPC worker registry listening on %s", registryListener.Addr())
		running++
		go func() { done <- registry.Serve(registryListener) }()
	}
	log.Printf("ranking HTTP query gateway listening on %s", listener.Addr())
	go func() { done <- server.Serve(listener) }()
	var serveErr error
	select {
	case serveErr = <-done:
		running--
	case <-ctx.Done():
	}
	// Stop accepting membership changes before releasing the worker connections.
	if registry != nil {
		forceStop := time.AfterFunc(5*time.Second, registry.Stop)
		registry.GracefulStop()
		forceStop.Stop()
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		return fmt.Errorf("stop HTTP gateway: %w", err)
	}
	for i := 0; i < running; i++ {
		<-done
	}
	return serveErr
}
