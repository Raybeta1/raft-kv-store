package raft_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Raybeta1/raft-kv-store/internal/memnet"
	"github.com/Raybeta1/raft-kv-store/raft"
	"github.com/Raybeta1/raft-kv-store/wal"
)

// cluster runs n Raft nodes over memnet. Each node's "state machine" is the
// list of commands it applied; the harness checks every node applies the same
// command at every index.
type cluster struct {
	t        *testing.T
	n        int
	net      *memnet.Network
	dirs     []string
	snapEvery int

	mu      sync.Mutex
	nodes   []*raft.Node
	applied []map[uint64]string // per node
	global  map[uint64]string   // first value applied at each index, any node
	errs    []string
	done    []chan struct{}
}

func newCluster(t *testing.T, n int, snapEvery int) *cluster {
	t.Helper()
	c := &cluster{t: t, n: n, net: memnet.New(), snapEvery: snapEvery,
		nodes: make([]*raft.Node, n+1), applied: make([]map[uint64]string, n+1),
		global: map[uint64]string{}, dirs: make([]string, n+1), done: make([]chan struct{}, n+1)}
	base := t.TempDir()
	for i := 1; i <= n; i++ {
		c.dirs[i] = filepath.Join(base, fmt.Sprint(i))
		c.start(i)
	}
	t.Cleanup(c.shutdown)
	return c
}

func (c *cluster) peers() []int {
	var p []int
	for i := 1; i <= c.n; i++ {
		p = append(p, i)
	}
	return p
}

func (c *cluster) start(i int) {
	c.t.Helper()
	st, hs, snap, ents, err := wal.Open(c.dirs[i], wal.Options{NoSync: true})
	if err != nil {
		c.t.Fatalf("open wal %d: %v", i, err)
	}
	applyCh := make(chan raft.ApplyMsg)
	rf := raft.New(raft.Config{
		ID: i, Peers: c.peers(), Transport: c.net.Transport(i), Storage: st,
		HardState: hs, Snapshot: snap, Entries: ents, ApplyCh: applyCh,
		ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond, RPCTimeout: 100 * time.Millisecond,
	})
	done := make(chan struct{})
	c.mu.Lock()
	c.nodes[i] = rf
	c.applied[i] = map[uint64]string{}
	c.done[i] = done
	c.mu.Unlock()
	c.net.Register(i, rf)
	go c.applyLoop(i, rf, applyCh, done)
}

func (c *cluster) applyLoop(i int, rf *raft.Node, ch chan raft.ApplyMsg, done chan struct{}) {
	var last uint64
	for {
		var m raft.ApplyMsg
		select {
		case m = <-ch:
		case <-done:
			return
		}
		c.mu.Lock()
		if m.SnapshotValid {
			var st map[uint64]string
			if err := json.Unmarshal(m.Snapshot, &st); err != nil {
				c.errs = append(c.errs, err.Error())
			}
			c.applied[i] = st
			last = m.SnapshotIndex
			c.mu.Unlock()
			continue
		}
		if m.CommandIndex != last+1 {
			c.errs = append(c.errs, fmt.Sprintf("node %d applied %d after %d", i, m.CommandIndex, last))
		}
		last = m.CommandIndex
		v := string(m.Command)
		c.applied[i][m.CommandIndex] = v
		if g, ok := c.global[m.CommandIndex]; ok && g != v {
			c.errs = append(c.errs, fmt.Sprintf("index %d: node %d applied %q, another applied %q", m.CommandIndex, i, v, g))
		} else {
			c.global[m.CommandIndex] = v
		}
		var snap []byte
		if c.snapEvery > 0 && m.CommandIndex%uint64(c.snapEvery) == 0 {
			snap, _ = json.Marshal(c.applied[i])
		}
		c.mu.Unlock()
		if snap != nil {
			rf.Snapshot(m.CommandIndex, snap)
		}
	}
}

func (c *cluster) crash(i int) {
	c.net.Unregister(i)
	c.mu.Lock()
	rf, done := c.nodes[i], c.done[i]
	c.nodes[i] = nil
	c.mu.Unlock()
	if rf != nil {
		rf.Stop()
		close(done)
	}
}

func (c *cluster) shutdown() {
	for i := 1; i <= c.n; i++ {
		c.crash(i)
	}
	c.check()
}

func (c *cluster) check() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.errs {
		c.t.Error(e)
	}
}

func (c *cluster) node(i int) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[i]
}

// checkOneLeader waits for exactly one leader among nodes that can reach a
// majority and returns it.
func (c *cluster) checkOneLeader(exclude ...int) int {
	c.t.Helper()
	skip := map[int]bool{}
	for _, e := range exclude {
		skip[e] = true
	}
	for iter := 0; iter < 30; iter++ {
		time.Sleep(100 * time.Millisecond)
		leaders := map[uint64][]int{}
		for i := 1; i <= c.n; i++ {
			if rf := c.node(i); rf != nil && !skip[i] {
				if s := rf.Status(); s.Role == raft.Leader {
					leaders[s.Term] = append(leaders[s.Term], i)
				}
			}
		}
		var lastTerm uint64
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders", term, len(ls))
			}
			lastTerm = max(lastTerm, term)
		}
		if len(leaders) > 0 {
			return leaders[lastTerm][0]
		}
	}
	c.t.Fatalf("expected one leader, got none")
	return 0
}

func (c *cluster) checkNoLeader(ids ...int) {
	c.t.Helper()
	for _, i := range ids {
		if rf := c.node(i); rf != nil && rf.Status().Role == raft.Leader {
			c.t.Fatalf("node %d is leader but should not be", i)
		}
	}
}

func (c *cluster) nCommitted(index uint64) (int, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	count, val := 0, ""
	for i := 1; i <= c.n; i++ {
		if v, ok := c.applied[i][index]; ok {
			count++
			val = v
		}
	}
	return count, val
}

// one submits cmd and waits until at least expected nodes applied it.
func (c *cluster) one(cmd string, expected int) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	start := 0
	for time.Now().Before(deadline) {
		var index uint64
		ok := false
		for j := 0; j < c.n; j++ {
			start = start%c.n + 1
			if rf := c.node(start); rf != nil {
				if idx, _, isLeader := rf.Start([]byte(cmd)); isLeader {
					index, ok = idx, true
					break
				}
			}
		}
		if ok {
			t1 := time.Now()
			for time.Since(t1) < 2*time.Second {
				n, v := c.nCommitted(index)
				if n >= expected && v == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
	c.t.Fatalf("one(%q) failed to reach agreement on %d nodes", cmd, expected)
	return 0
}

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.checkOneLeader()
	term := c.node(l).Status().Term
	time.Sleep(1 * time.Second)
	if t2 := c.node(c.checkOneLeader()).Status().Term; t2 != term {
		t.Fatalf("term changed without failures: %d -> %d", term, t2)
	}
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 3, 0)
	l1 := c.checkOneLeader()
	c.net.Partition([]int{l1})
	if l2 := c.checkOneLeader(l1); l2 == l1 {
		t.Fatalf("partitioned leader %d still the only leader", l1)
	}
	// Old leader rejoins: must not disturb things beyond one leader.
	c.net.Heal()
	l3 := c.checkOneLeader()
	// Lose a majority: no leader can be elected.
	other := 1
	for other == l3 {
		other++
	}
	c.net.Partition([]int{l3}, []int{other})
	time.Sleep(1 * time.Second)
	c.checkNoLeader(other)
	c.net.Heal()
	c.checkOneLeader()
}

func TestBasicAgreement(t *testing.T) {
	c := newCluster(t, 5, 0)
	for i := 1; i <= 20; i++ {
		c.one(fmt.Sprint("cmd", i), 5)
	}
}

func TestFollowerFailure(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.one("a", 3)
	l := c.checkOneLeader()
	f := l%3 + 1
	c.net.Partition([]int{f})
	c.one("b", 2)
	c.one("c", 2)
	c.net.Heal()
	c.one("d", 3)
}

func TestMinorityCannotCommit(t *testing.T) {
	c := newCluster(t, 5, 0)
	c.one("x", 5)
	l := c.checkOneLeader()
	// Leave the leader with only one follower.
	f := l%5 + 1
	var rest []int
	for i := 1; i <= 5; i++ {
		if i != l && i != f {
			rest = append(rest, i)
		}
	}
	c.net.Partition([]int{l, f}, rest)
	idx, _, ok := c.node(l).Start([]byte("lost"))
	if !ok {
		t.Fatalf("leader rejected Start")
	}
	time.Sleep(1 * time.Second)
	if n, v := c.nCommitted(idx); n > 0 && v == "lost" {
		t.Fatalf("minority committed an entry")
	}
	c.net.Heal()
	c.one("after-heal", 5)
}

func TestPersistenceAcrossFullRestart(t *testing.T) {
	c := newCluster(t, 3, 0)
	for i := 0; i < 10; i++ {
		c.one(fmt.Sprint("p", i), 3)
	}
	for i := 1; i <= 3; i++ {
		c.crash(i)
	}
	for i := 1; i <= 3; i++ {
		c.start(i)
	}
	c.one("after-restart", 3)
	if n, v := c.nCommitted(2); n != 3 || v != "p0" {
		t.Fatalf("restarted nodes did not re-apply their logs: n=%d", n)
	}
}

func TestSnapshotCatchUp(t *testing.T) {
	c := newCluster(t, 3, 10)
	c.one("first", 3)
	l := c.checkOneLeader()
	lag := l%3 + 1
	c.crash(lag)
	for i := 0; i < 60; i++ {
		c.one(fmt.Sprint("s", i), 2)
	}
	if s := c.node(l).Status(); s.SnapIndex == 0 {
		t.Fatalf("leader did not snapshot: %+v", s)
	}
	// The restarted node is behind the leader's snapshot, so it must be
	// brought up to date with InstallSnapshot.
	c.start(lag)
	idx := c.one("caught-up", 3)
	if n, _ := c.nCommitted(idx); n != 3 {
		t.Fatalf("lagging node did not catch up")
	}
	// And it must survive a restart from its own snapshot + WAL.
	c.crash(lag)
	c.start(lag)
	c.one("again", 3)
}

func TestReadIndexRejectsDeposedLeader(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.one("w", 3)
	old := c.checkOneLeader()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	if _, err := c.node(old).ReadIndex(ctx); err != nil {
		t.Fatalf("leader ReadIndex: %v", err)
	}
	cancel()

	c.net.Partition([]int{old})
	c.checkOneLeader(old)
	c.one("w2", 2)
	// The old leader may still think it is leader, but ReadIndex must not succeed.
	ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := c.node(old).ReadIndex(ctx); err == nil {
		t.Fatalf("deposed leader served a ReadIndex")
	} else if !errors.Is(err, raft.ErrNotLeader) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestChaos crashes and restarts nodes and partitions the network while a
// lossy, reordering network carries traffic, then checks every node applied
// the same commands.
func TestChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	c := newCluster(t, 5, 25)
	c.net.SetUnreliable(0.1, 20*time.Millisecond)
	stop := time.Now().Add(8 * time.Second)
	i := 0
	for time.Now().Before(stop) {
		for j := 1; j <= 5; j++ {
			if rf := c.node(j); rf != nil {
				rf.Start([]byte(fmt.Sprint("chaos", i)))
				i++
			}
		}
		switch rand.IntN(4) {
		case 0:
			if v := rand.IntN(5) + 1; c.node(v) != nil {
				c.crash(v)
			}
		case 1:
			for j := 1; j <= 5; j++ {
				if c.node(j) == nil {
					c.start(j)
					break
				}
			}
		case 2:
			perm := rand.Perm(5)
			cut := rand.IntN(4) + 1
			var a, b []int
			for k, p := range perm {
				if k < cut {
					a = append(a, p+1)
				} else {
					b = append(b, p+1)
				}
			}
			c.net.Partition(a, b)
		case 3:
			c.net.Heal()
		}
		time.Sleep(time.Duration(rand.IntN(300)) * time.Millisecond)
	}
	c.net.SetUnreliable(0, 0)
	c.net.Heal()
	for j := 1; j <= 5; j++ {
		if c.node(j) == nil {
			c.start(j)
		}
	}
	c.one("final", 5)
	c.check()
}
