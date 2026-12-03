package kv

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

// Endpoint is one server as seen by a client (in-process, or over gRPC).
type Endpoint interface {
	Get(ctx context.Context, key string) (string, bool, error)
	Mutate(ctx context.Context, op Op) error
}

// Clerk is a client that finds the leader and retries until an operation
// succeeds. Every write carries (ClientID, Seq), so a retry of a write that
// actually applied is ignored by the servers. A Clerk runs one operation at a
// time.
type Clerk struct {
	mu        sync.Mutex
	endpoints map[int]Endpoint
	ids       []int
	leader    int
	clientID  uint64
	seq       uint64

	// AttemptTimeout bounds a single request to a single server.
	AttemptTimeout time.Duration
}

// NewClerk creates a client for the given servers (by node ID).
func NewClerk(endpoints map[int]Endpoint) *Clerk {
	c := &Clerk{endpoints: endpoints, clientID: rand.Uint64() | 1, AttemptTimeout: time.Second}
	for id := range endpoints {
		c.ids = append(c.ids, id)
	}
	c.leader = c.ids[rand.IntN(len(c.ids))]
	return c
}

// ClientID returns the clerk's unique ID.
func (c *Clerk) ClientID() uint64 { return c.clientID }

func (c *Clerk) Get(ctx context.Context, key string) (string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var val string
	var found bool
	err := c.retry(ctx, func(ctx context.Context, ep Endpoint) error {
		var err error
		val, found, err = ep.Get(ctx, key)
		return err
	})
	return val, found, err
}

func (c *Clerk) Put(ctx context.Context, key, value string) error {
	return c.mutate(ctx, Op{Kind: OpPut, Key: key, Value: value})
}

func (c *Clerk) Append(ctx context.Context, key, value string) error {
	return c.mutate(ctx, Op{Kind: OpAppend, Key: key, Value: value})
}

func (c *Clerk) Delete(ctx context.Context, key string) error {
	return c.mutate(ctx, Op{Kind: OpDelete, Key: key})
}

func (c *Clerk) mutate(ctx context.Context, op Op) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	op.ClientID, op.Seq = c.clientID, c.seq
	return c.retry(ctx, func(ctx context.Context, ep Endpoint) error {
		return ep.Mutate(ctx, op)
	})
}

func (c *Clerk) retry(ctx context.Context, call func(context.Context, Endpoint) error) error {
	backoff := 5 * time.Millisecond
	tried := 0
	for {
		actx, cancel := context.WithTimeout(ctx, c.AttemptTimeout)
		err := call(actx, c.endpoints[c.leader])
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var nl *NotLeaderError
		if errors.As(err, &nl) && nl.LeaderID != c.leader && c.endpoints[nl.LeaderID] != nil {
			c.leader = nl.LeaderID // follow the redirect
		} else {
			// Unknown leader, timeout, or unreachable: try the next server.
			c.leader = c.next(c.leader)
		}
		tried++
		if tried%len(c.ids) == 0 {
			// Went round every server: probably an election in progress.
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return ctx.Err()
			}
			backoff = min(2*backoff, 200*time.Millisecond)
		}
	}
}

func (c *Clerk) next(cur int) int {
	for i, id := range c.ids {
		if id == cur {
			return c.ids[(i+1)%len(c.ids)]
		}
	}
	return c.ids[0]
}
