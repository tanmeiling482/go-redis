package redis

import (
	"context"
	"sync"
	"sync/atomic"
)

type PubSub struct {
	mu      sync.Mutex
	closed  int32
	cancel  context.CancelFunc
	ctx     context.Context
	exit    chan struct{}
	// ... other fields
}

func (c *PubSub) Close() error {
	if !atomic.CompareAndSwapInt32(&c.closed, 0, 1) {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.cancel != nil {
		c.cancel()
	}
	close(c.exit)
	return nil
}

func (c *PubSub) reconnectLoop() {
	for {
		select {
		case <-c.ctx.Done():
			return
		default:
			if atomic.LoadInt32(&c.closed) == 1 {
				return
			}
			// Perform reconnection logic...
		}
	}
}