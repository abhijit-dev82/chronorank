package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"math"
	"sync/atomic"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/registryclient"
	"google.golang.org/grpc"
)

// A replica keeps its name across restarts and gets a fresh instance ID per
// process. Both registration and ranking replies use this same identity.
type workerIdentity struct {
	scope      string
	shardID    string
	replicaID  string
	instanceID string
}

type workerRegistration struct {
	workerIdentity
	conn           *grpc.ClientConn
	client         workerv1.ShardRegistryClient
	endpoint       string
	readyLeaseEnds atomic.Pointer[time.Time]
}

func newWorkerRegistration(registry string, id workerIdentity, endpoint, token string) (*workerRegistration, error) {
	if registry == "" && id == (workerIdentity{}) && endpoint == "" {
		return nil, nil
	}
	if registry == "" || id.scope == "" || id.shardID == "" || endpoint == "" {
		return nil, errors.New("self-registration requires -registry, -scope, -shard-id and -advertise")
	}
	if !workerv1.ValidIdentity(id.scope) || !workerv1.ValidIdentity(id.shardID) {
		return nil, errors.New("-scope and -shard-id require 1–256 UTF-8 bytes with no surrounding whitespace or control characters")
	}
	if id.replicaID != "" && !workerv1.ValidIdentity(id.replicaID) {
		return nil, errors.New("-replica-id requires 1–256 UTF-8 bytes with no surrounding whitespace or control characters")
	}
	if err := registryclient.ValidateEndpoint(endpoint); err != nil {
		return nil, fmt.Errorf("-advertise: %w", err)
	}
	conn, err := registryclient.Dial(registry, token)
	if err != nil {
		return nil, err
	}
	id.instanceID = rand.Text()
	return &workerRegistration{workerIdentity: id, conn: conn, client: workerv1.NewShardRegistryClient(conn), endpoint: endpoint}, nil
}

func (r *workerRegistration) heartbeat(ctx context.Context, ready bool) (time.Duration, error) {
	// The registry may grant the lease any time between send and reply. Use
	// the local monotonic send time so the probe cannot extend the lease by
	// the time spent waiting for the reply.
	sent := time.Now()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	reply, err := r.client.Heartbeat(ctx, &workerv1.HeartbeatRequest{
		Scope: r.scope, ShardId: r.shardID, ReplicaId: r.replicaID, InstanceId: r.instanceID, Endpoint: r.endpoint, Ready: ready,
	})
	if err != nil {
		r.readyLeaseEnds.Store(nil)
		return 0, err
	}
	millis := reply.GetLeaseMillis()
	if millis < 3000 || millis > math.MaxInt64/int64(time.Millisecond) {
		r.readyLeaseEnds.Store(nil)
		return 0, fmt.Errorf("invalid registry lease %dms", millis)
	}
	if ready && r.replicaID != "" {
		until := sent.Add(time.Duration(millis) * time.Millisecond)
		r.readyLeaseEnds.Store(&until)
	} else {
		r.readyLeaseEnds.Store(nil)
	}
	// Renew early enough to retry within the lease.
	intervalMillis := min(millis/3, time.Minute.Milliseconds())
	return time.Duration(intervalMillis) * time.Millisecond, nil
}

// HA rollouts can replace the next warm copy once this process has caught
// up and the shared registry can route queries to its active lease.
func (r *workerRegistration) registeredForTraffic() bool {
	if r == nil || r.replicaID == "" {
		return true
	}
	until := r.readyLeaseEnds.Load()
	return until != nil && time.Now().Before(*until)
}

// start is called after the worker's listeners are bound. Registration has
// its own retry loop so a registry outage never interrupts Kafka recovery.
func (r *workerRegistration) start(parent context.Context, caughtUp <-chan struct{}) func() {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ready, acknowledged, failed := false, false, false
		for ctx.Err() == nil {
			wait, err := r.heartbeat(ctx, ready)
			if err != nil {
				if !failed && ctx.Err() == nil {
					log.Printf("registry heartbeat for %q/%q failed, retrying: %v", r.scope, r.shardID, err)
				}
				failed = true
				wait = time.Second
			} else {
				if !acknowledged || failed {
					log.Printf("registered worker %q/%q", r.scope, r.shardID)
				}
				acknowledged, failed = true, false
			}
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
			case <-caughtUp:
				ready = true
				caughtUp = nil
			case <-timer.C:
			}
			timer.Stop()
		}
		// Keep the logical shard in the expected membership during restarts.
		// If the registry is unreachable, lease expiry has the same effect.
		if acknowledged {
			if _, err := r.heartbeat(context.Background(), false); err != nil {
				log.Printf("could not mark worker %q/%q unavailable: %v", r.scope, r.shardID, err)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
