package query

import (
	"container/list"
	"context"
	"sync"
)

// rpcLimiter hands a released slot directly to the oldest waiting RPC. A
// newcomer cannot steal a grant while a queued goroutine is being scheduled.
type rpcLimiter struct {
	mu      sync.Mutex
	active  int
	waiting list.List
}

func (l *rpcLimiter) acquire(ctx context.Context) error {
	l.mu.Lock()
	if l.active < maxFanout {
		l.active++
		l.mu.Unlock()
		return nil
	}
	grant := make(chan struct{})
	item := l.waiting.PushBack(grant)
	l.mu.Unlock()
	select {
	case <-grant:
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		select {
		case <-grant:
			l.releaseLocked()
		default:
			l.waiting.Remove(item)
		}
		l.mu.Unlock()
		return ctx.Err()
	}
}
func (l *rpcLimiter) release() { l.mu.Lock(); l.releaseLocked(); l.mu.Unlock() }
func (l *rpcLimiter) releaseLocked() {
	next := l.waiting.Front()
	if next == nil {
		l.active--
		return
	}
	grant := l.waiting.Remove(next).(chan struct{})
	close(grant)
}
