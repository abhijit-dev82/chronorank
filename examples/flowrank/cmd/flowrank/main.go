// Command flowrank archives normalized metrics or serves their configured ranking windows.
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

	"github.com/abhijit-dev82/chronorank/services/registryclient"
	_ "github.com/lib/pq"
)

//go:embed schema.sql
var schema string

func run(ctx context.Context) error {
	mode := flag.String("mode", "serve", "init, init-topic, archive, or serve")
	broker := flag.String("broker", "127.0.0.1:9092", "Kafka bootstrap address")
	topic := flag.String("topic", "normalized-flows", "fixed Kafka input topic")
	listen := flag.String("listen", "127.0.0.1:8080", "worker HTTP listen address")
	grpcListen := flag.String("grpc-listen", "127.0.0.1:9091", "gRPC listen address for the query gateway")
	grpcCert := flag.String("grpc-cert", "", "PEM certificate chain for gRPC TLS")
	grpcKey := flag.String("grpc-key", "", "PEM private key for gRPC TLS")
	registry := flag.String("registry", "", "gRPC registry endpoint for worker self-registration")
	epoch := flag.Int64("ownership-epoch", 0, "staged single-owner epoch (zero selects legacy routing)")
	scope := flag.String("scope", "", "ranking scope served by this worker")
	shardID := flag.String("shard-id", "", "stable logical shard ID within the scope")
	replicaID := flag.String("replica-id", "", "stable replica ID within the shard for shared registry mode")
	advertise := flag.String("advertise", "", "grpc:// or grpcs:// worker endpoint reachable from the query gateway")
	retention := flag.Duration("retention", 4*time.Hour, "ranking history (whole minutes)")
	engine := flag.String("engine", "minute", "ranking backend: minute or rings")
	var periods []time.Duration
	flag.Func("periods", "ascending ranking periods, e.g. 5m,15m,30m (physical levels in rings mode)", func(value string) error {
		var err error
		periods, err = parsePeriods(value)
		return err
	})
	format := flag.String("metric-format", "json", "Kafka record format: json or protobuf")
	field := flag.String("score-field", "bytes", "numeric field to sum, e.g. counters.packets")
	descriptor := flag.String("proto-descriptor", "", "binary FileDescriptorSet including imports (protobuf serving)")
	messageName := flag.String("proto-message", "", "fully qualified protobuf message name (protobuf serving)")
	flag.Parse()
	identity := workerIdentity{scope: *scope, shardID: *shardID, replicaID: *replicaID}
	if *epoch < 0 || (*epoch > 0 && *mode != "serve" && *mode != "archive" && *mode != "init-topic") {
		return errors.New("-ownership-epoch requires a positive epoch in serve, archive, or init-topic mode")
	}
	if *mode != "serve" && (*registry != "" || *shardID != "" || *replicaID != "" || *advertise != "") {
		return fmt.Errorf("worker registration flags require -mode serve")
	}
	if *mode != "serve" && *scope != "" && *epoch == 0 {
		return errors.New("-scope requires registration or a managed archive epoch")
	}
	if *format != "json" && *format != "protobuf" {
		return fmt.Errorf("unknown metric format %q", *format)
	}
	db, err := sql.Open("postgres", os.Getenv("FLOWRANK_DSN"))
	if err != nil {
		return err
	}
	defer db.Close()
	a := postgresArchive{db: db, topic: *topic}
	f := kafkaFeed{broker: *broker, topic: *topic, format: *format}
	switch *mode {
	case "init":
		_, err := db.ExecContext(ctx, schema)
		return err
	case "archive", "init-topic":
		binding, err := bindOwnership(ctx, os.Getenv("CHRONORANK_REGISTRY_DSN"), identity, *topic, *epoch, false)
		if err != nil {
			return err
		}
		if binding != nil {
			defer binding.db.Close()
		}
		if *mode == "init-topic" {
			if binding == nil {
				return errors.New("init-topic requires a staged scope and ownership epoch")
			}
			_, err := a.initialize(ctx, binding.source(f))
			return err
		}
		return a.follow(ctx, f, binding, nil)
	case "serve":
		reg, err := newWorkerRegistration(*registry, identity, *advertise, os.Getenv(registryclient.TokenEnv))
		if err != nil {
			return err
		}
		if reg != nil {
			defer reg.conn.Close()
			identity = reg.workerIdentity
		}
		binding, err := bindOwnership(ctx, os.Getenv("CHRONORANK_REGISTRY_DSN"), identity, *topic, *epoch, true)
		if err != nil {
			return err
		}
		if binding != nil {
			defer binding.db.Close()
		}
		p, err := newProjection(*format, *field, *descriptor, *messageName)
		if err != nil {
			return err
		}
		r, closeRanker, err := newWorkerRanker(*engine, *retention, periods, time.Now)
		if err != nil {
			return err
		}
		defer closeRanker()
		var ready atomic.Bool
		archiveReads := newStrictArchive(binding, a, *retention, p, periods...)
		rpcServer, err := newWorkerServer(r, &ready, p.id, identity, *grpcCert, *grpcKey, archiveReads)
		if err != nil {
			return err
		}
		server := &http.Server{Addr: *listen, Handler: workerHTTP(r, &ready, p.id, reg, binding != nil), ReadHeaderTimeout: 5 * time.Second}
		return serveWorker(ctx, server, rpcServer, *grpcListen, func(ctx context.Context) error {
			caughtUp := make(chan struct{})
			if reg != nil {
				stop := reg.start(ctx, caughtUp)
				defer stop()
			}
			defer ready.Store(false)
			return recoverAndFollowOwned(ctx, a, f, r, *retention, p, time.Now, nil, func() {
				ready.Store(true)
				close(caughtUp)
			}, binding)
		})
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
