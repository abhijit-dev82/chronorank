package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"time"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"github.com/abhijit-dev82/chronorank/services/registryclient"
	"google.golang.org/grpc"
)

// shardID names the stable owner of ranked keys. instanceID identifies this
// process so delayed heartbeats cannot displace a live replacement.
type workerRegistration struct {
	conn       *grpc.ClientConn
	client     workerv1.ShardRegistryClient
	scope      string
	shardID    string
	instanceID string
	endpoint   string
}

func newWorkerRegistration(registry, scope, shardID, endpoint, token string) (*workerRegistration, error) {
	if registry == "" && scope == "" && shardID == "" && endpoint == "" {
		return nil, nil
	}
	if registry == "" || scope == "" || shardID == "" || endpoint == "" {
		return nil, errors.New("self-registration requires -registry, -scope, -shard-id and -advertise")
	}
	if !workerv1.ValidIdentity(scope) || !workerv1.ValidIdentity(shardID) {
		return nil, errors.New("-scope and -shard-id require 1–256 UTF-8 bytes with no surrounding whitespace or control characters")
	}
	if err := registryclient.ValidateEndpoint(endpoint); err != nil {
		return nil, fmt.Errorf("-advertise: %w", err)
	}
	conn, err := registryclient.Dial(registry, token)
	if err != nil {
		return nil, err
	}
	return &workerRegistration{
		conn: conn, client: workerv1.NewShardRegistryClient(conn),
		scope: scope, shardID: shardID, instanceID: rand.Text(), endpoint: endpoint,
	}, nil
}

func (r *workerRegistration) heartbeat(ctx context.Context, ready bool) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	reply, err := r.client.Heartbeat(ctx, &workerv1.HeartbeatRequest{
		Scope: r.scope, ShardId: r.shardID, InstanceId: r.instanceID, Endpoint: r.endpoint, Ready: ready,
	})
	if err != nil {
		return 0, err
	}
	if reply.GetLeaseMillis() < 3000 {
		return 0, fmt.Errorf("invalid registry lease %dms (minimum 3s)", reply.GetLeaseMillis())
	}
	// Renew early enough to retry within the lease. Bound the conversion to
	// time.Duration even if a registry advertises a very large int64 lease.
	intervalMillis := min(reply.LeaseMillis/3, time.Minute.Milliseconds())
	return time.Duration(intervalMillis) * time.Millisecond, nil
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
