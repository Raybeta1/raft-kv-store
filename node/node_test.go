package node_test

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/Raybeta1/raft-kv-store/node"
	"github.com/Raybeta1/raft-kv-store/raft"
	"github.com/Raybeta1/raft-kv-store/transport"
)

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// TestGRPCClusterEndToEnd runs a real 3-node cluster over gRPC: writes, a
// leader crash, a read from the new leader, and recovery of the crashed node
// from its WAL and snapshot.
func TestGRPCClusterEndToEnd(t *testing.T) {
	dir := t.TempDir()
	addrs := map[int]string{1: freeAddr(t), 2: freeAddr(t), 3: freeAddr(t)}
	nodes := map[int]*node.Node{}
	start := func(id int) {
		n, err := node.Start(node.Config{ID: id, Peers: addrs, DataDir: filepath.Join(dir, fmt.Sprint(id)),
			SnapshotThreshold: 50, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
	}
	for id := 1; id <= 3; id++ {
		start(id)
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	ck, closeFn, err := transport.Dial(addrs)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFn()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for i := 0; i < 120; i++ { // enough to trigger snapshots
		if err := ck.Put(ctx, fmt.Sprintf("k%d", i), fmt.Sprint(i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if err := ck.Append(ctx, "k0", "+x"); err != nil {
		t.Fatal(err)
	}

	leader := 0
	for id, n := range nodes {
		if n.Raft.Status().Role == raft.Leader {
			leader = id
		}
	}
	if leader == 0 {
		t.Fatal("no leader")
	}
	nodes[leader].Stop()
	delete(nodes, leader)

	if v, ok, err := ck.Get(ctx, "k0"); err != nil || !ok || v != "0+x" {
		t.Fatalf("get after failover = %q %v %v", v, ok, err)
	}
	if err := ck.Delete(ctx, "k1"); err != nil {
		t.Fatal(err)
	}

	// The crashed node recovers from disk and catches up.
	start(leader)
	deadline := time.Now().Add(10 * time.Second)
	for {
		want := nodes[leader].Raft.Status()
		var other raft.Status
		for id, n := range nodes {
			if id != leader {
				other = n.Raft.Status()
			}
		}
		if want.LastApplied >= other.CommitIndex && want.LastApplied > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node did not catch up: %+v vs %+v", want, other)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, ok, err := ck.Get(ctx, "k1"); err != nil || ok {
		t.Fatalf("deleted key still present: %v %v", ok, err)
	}
}
