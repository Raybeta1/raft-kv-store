// Package memnet is an in-process network for tests. It routes Raft RPCs
// between nodes and can inject faults: crashed nodes, partitions, message
// loss, and random delay (which also reorders messages).
package memnet

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Raybeta1/raft-kv-store/raft"
)

var ErrUnreachable = errors.New("memnet: unreachable")

// Network connects nodes by ID.
type Network struct {
	mu       sync.Mutex
	handlers map[int]any
	group    map[int]int // partition group per node; nodes talk only within a group
	dropRate float64
	maxDelay time.Duration
	rpcs     int64
}

func New() *Network {
	return &Network{handlers: map[int]any{}, group: map[int]int{}}
}

// Register makes a node reachable (e.g. after (re)start). h is whatever the
// callers' fn expects: a raft.Handler for Raft RPCs, possibly also a KV server.
func (n *Network) Register(id int, h any) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
}

// Unregister makes a node unreachable (e.g. crashed).
func (n *Network) Unregister(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, id)
}

// Partition splits nodes into groups; nodes in different groups cannot talk.
// Nodes not listed stay in group 0.
func (n *Network) Partition(groups ...[]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = map[int]int{}
	for g, ids := range groups {
		for _, id := range ids {
			n.group[id] = g + 1
		}
	}
}

// Heal removes all partitions.
func (n *Network) Heal() { n.Partition() }

// SetUnreliable sets the probability that a message (request or reply) is
// lost, and the maximum random delivery delay.
func (n *Network) SetUnreliable(dropRate float64, maxDelay time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate, n.maxDelay = dropRate, maxDelay
}

// RPCCount returns the number of RPCs attempted.
func (n *Network) RPCCount() int64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.rpcs
}

// ClientBase is the first ID treated as a client. Clients are not subject to
// partitions (they can reach any live server) but do see loss and delay.
const ClientBase = 1000

// Reachable reports whether from can currently talk to to.
func (n *Network) Reachable(from, to int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.reachableLocked(from, to)
}

func (n *Network) reachableLocked(from, to int) bool {
	_, ok := n.handlers[to]
	return ok && (from >= ClientBase || n.group[from] == n.group[to])
}

// Call delivers a request from -> to through the faulty network, running fn
// on the destination. Used for both Raft RPCs and client requests.
func Call[T any](ctx context.Context, n *Network, from, to int, fn func(h any) (T, error)) (T, error) {
	var zero T
	n.mu.Lock()
	n.rpcs++
	h := n.handlers[to]
	ok := n.reachableLocked(from, to)
	drop, delay := n.dropRate, n.maxDelay
	n.mu.Unlock()

	if !ok || (drop > 0 && rand.Float64() < drop) {
		// Lost request: the caller only finds out by timing out, but don't
		// make tests wait for the full timeout every time.
		wait(ctx, time.Duration(rand.Int64N(int64(10*time.Millisecond))))
		return zero, ErrUnreachable
	}
	if delay > 0 {
		if !wait(ctx, time.Duration(rand.Int64N(int64(delay)))) {
			return zero, ctx.Err()
		}
	}
	res, err := fn(h)
	if err != nil {
		return zero, err
	}
	if drop > 0 && rand.Float64() < drop {
		return zero, ErrUnreachable // lost reply
	}
	if !n.Reachable(from, to) {
		return zero, ErrUnreachable // partitioned while in flight
	}
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	return res, nil
}

func wait(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Transport returns a raft.Transport for node `from`.
func (n *Network) Transport(from int) raft.Transport { return &transport{n: n, from: from} }

type transport struct {
	n    *Network
	from int
}

func (t *transport) RequestVote(ctx context.Context, to int, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return Call(ctx, t.n, t.from, to, func(h any) (*raft.RequestVoteReply, error) {
		return h.(raft.Handler).HandleRequestVote(a), nil
	})
}

func (t *transport) AppendEntries(ctx context.Context, to int, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	// Copy entries: the receiver must not share memory with the sender.
	cp := *a
	cp.Entries = append([]raft.Entry(nil), a.Entries...)
	return Call(ctx, t.n, t.from, to, func(h any) (*raft.AppendEntriesReply, error) {
		return h.(raft.Handler).HandleAppendEntries(&cp), nil
	})
}

func (t *transport) InstallSnapshot(ctx context.Context, to int, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return Call(ctx, t.n, t.from, to, func(h any) (*raft.InstallSnapshotReply, error) {
		return h.(raft.Handler).HandleInstallSnapshot(a), nil
	})
}
