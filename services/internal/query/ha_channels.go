package query

import (
	"context"
	"sync"

	workerv1 "github.com/abhijit-dev82/chronorank/services/api/worker/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The registry can change Pod addresses indefinitely. Each gateway keeps a
// bounded cache and evicts idle channels only. Active RPCs hold a reference;
// even a concurrent shutdown cannot close a connection underneath them.
const maxReplicaChannels = 256

type replicaChannels struct {
	mu     sync.Mutex
	byAddr map[workerEndpoint]*replicaChannel
	closed bool
}

type replicaChannel struct {
	conn *grpc.ClientConn
	refs int
}

func (c *replicaChannels) acquire(endpoint workerEndpoint) (*replicaChannel, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, status.Error(codes.Unavailable, "gateway is closing")
	}
	if e := c.byAddr[endpoint]; e != nil {
		e.refs++
		return e, nil
	}
	if len(c.byAddr) >= maxReplicaChannels {
		// At most maxFanout RPCs can hold references, leaving idle channels
		// available for eviction when this substantially larger cache is full.
		for addr, entry := range c.byAddr {
			if entry.refs == 0 {
				delete(c.byAddr, addr)
				_ = entry.conn.Close()
				break
			}
		}
	}
	conn, err := dialWorker(endpoint)
	if err != nil {
		return nil, status.Error(codes.Internal, "invalid registered worker transport")
	}
	if c.byAddr == nil {
		c.byAddr = make(map[workerEndpoint]*replicaChannel)
	}
	e := &replicaChannel{conn: conn, refs: 1}
	c.byAddr[endpoint] = e
	return e, nil
}

func (c *replicaChannels) call(ctx context.Context, ep workerEndpoint, req *workerv1.TopKRequest, opts ...grpc.CallOption) (*workerv1.TopKResponse, error) {
	e, err := c.acquire(ep)
	if err != nil {
		return nil, err
	}
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		e.refs--
		if c.closed && e.refs == 0 {
			_ = e.conn.Close()
		}
	}()
	return workerv1.NewRankingWorkerClient(e.conn).TopK(ctx, req, opts...)
}

func (c *replicaChannels) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	for _, e := range c.byAddr {
		if e.refs == 0 {
			_ = e.conn.Close()
		}
	}
	c.byAddr = nil
}
