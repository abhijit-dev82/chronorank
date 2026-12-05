package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"

	"google.golang.org/grpc"
)

// Bind both listeners before starting recovery. A failed bind leaves no
// partially serving process or Kafka consumer behind.
func serveWorker(ctx context.Context, httpServer *http.Server, rpc *grpc.Server, rpcAddr string, follow func(context.Context) error) error {
	httpListener, err := net.Listen("tcp", httpServer.Addr)
	if err != nil {
		return fmt.Errorf("worker HTTP listener: %w", err)
	}
	defer httpListener.Close()
	rpcListener, err := net.Listen("tcp", rpcAddr)
	if err != nil {
		return fmt.Errorf("worker gRPC listener: %w", err)
	}
	defer rpcListener.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, 3)
	go func() { errs <- httpServer.Serve(httpListener) }()
	go func() { errs <- rpc.Serve(rpcListener) }()
	go func() { errs <- follow(ctx) }()

	// A signal, recovery failure or listener failure stops all three. Both
	// servers use the same grace period for requests already in flight.
	remaining := 3
	select {
	case err = <-errs:
		remaining--
	case <-ctx.Done():
		err = ctx.Err()
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	drained := make(chan struct{})
	go func() { rpc.GracefulStop(); close(drained) }()
	if httpServer.Shutdown(shutdown) != nil {
		_ = httpServer.Close()
	}
	select {
	case <-drained:
	case <-shutdown.Done():
		rpc.Stop()
	}
	for i := 0; i < remaining; i++ {
		<-errs
	}
	return err
}
