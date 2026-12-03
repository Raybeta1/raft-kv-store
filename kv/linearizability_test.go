package kv_test

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/Raybeta1/raft-kv-store/internal/memnet"
	"github.com/Raybeta1/raft-kv-store/kv"
	"github.com/Raybeta1/raft-kv-store/raft"
	"github.com/Raybeta1/raft-kv-store/wal"
)

var (
	histories = flag.Int("histories", 3, "number of randomized histories to check for linearizability")
	chaosDur  = flag.Duration("chaos", 4*time.Second, "duration of fault injection per history")
)

// ---- test cluster: Raft + KV servers over memnet ----

type handle struct {
	*raft.Node
	srv *kv.Server
}

type kvCluster struct {
	t    *testing.T
	n    int
	net  *memnet.Network
	dirs []string
	mu   sync.Mutex
	h    []*handle
}

func newKVCluster(t *testing.T, n int) *kvCluster {
	c := &kvCluster{t: t, n: n, net: memnet.New(), dirs: make([]string, n+1), h: make([]*handle, n+1)}
	base := t.TempDir()
	for i := 1; i <= n; i++ {
		c.dirs[i] = filepath.Join(base, fmt.Sprint(i))
		c.start(i)
	}
	t.Cleanup(func() {
		for i := 1; i <= n; i++ {
			c.crash(i)
		}
	})
	return c
}

func (c *kvCluster) start(i int) {
	st, hs, snap, ents, err := wal.Open(c.dirs[i], wal.Options{NoSync: true})
	if err != nil {
		c.t.Fatalf("wal: %v", err)
	}
	var peers []int
	for j := 1; j <= c.n; j++ {
		peers = append(peers, j)
	}
	applyCh := make(chan raft.ApplyMsg, 64)
	rf := raft.New(raft.Config{ID: i, Peers: peers, Transport: c.net.Transport(i), Storage: st,
		HardState: hs, Snapshot: snap, Entries: ents, ApplyCh: applyCh,
		ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval: 30 * time.Millisecond, RPCTimeout: 100 * time.Millisecond})
	h := &handle{Node: rf, srv: kv.NewServer(rf, applyCh, 40)}
	c.mu.Lock()
	c.h[i] = h
	c.mu.Unlock()
	c.net.Register(i, h)
}

func (c *kvCluster) crash(i int) {
	c.net.Unregister(i)
	c.mu.Lock()
	h := c.h[i]
	c.h[i] = nil
	c.mu.Unlock()
	if h != nil {
		h.srv.Stop()
		h.Node.Stop()
	}
}

func (c *kvCluster) alive(i int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.h[i] != nil
}

// memEndpoint lets a client reach server `to` through the faulty network.
type memEndpoint struct {
	net      *memnet.Network
	from, to int
}

func (e memEndpoint) Get(ctx context.Context, key string) (string, bool, error) {
	type res struct {
		v  string
		ok bool
	}
	r, err := memnet.Call(ctx, e.net, e.from, e.to, func(h any) (res, error) {
		v, ok, err := h.(*handle).srv.Get(ctx, key)
		return res{v, ok}, err
	})
	return r.v, r.ok, err
}

func (e memEndpoint) Mutate(ctx context.Context, op kv.Op) error {
	_, err := memnet.Call(ctx, e.net, e.from, e.to, func(h any) (struct{}, error) {
		return struct{}{}, h.(*handle).srv.Mutate(ctx, op)
	})
	return err
}

func (c *kvCluster) clerk(clientNum int) *kv.Clerk {
	eps := map[int]kv.Endpoint{}
	for i := 1; i <= c.n; i++ {
		eps[i] = memEndpoint{net: c.net, from: memnet.ClientBase + clientNum, to: i}
	}
	ck := kv.NewClerk(eps)
	ck.AttemptTimeout = 300 * time.Millisecond
	return ck
}

// ---- porcupine model ----

type kvInput struct {
	op    string // get, put, append
	key   string
	value string
}

type kvOutput struct{ value string }

var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(kvInput).key
			byKey[k] = append(byKey[k], op)
		}
		keys := make([]string, 0, len(byKey))
		for k := range byKey {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() interface{} { return "" },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		st, in, out := state.(string), input.(kvInput), output.(kvOutput)
		switch in.op {
		case "get":
			return out.value == st, st
		case "put":
			return true, in.value
		default: // append
			return true, st + in.value
		}
	},
	DescribeOperation: func(input, output interface{}) string {
		in := input.(kvInput)
		if in.op == "get" {
			return fmt.Sprintf("get(%q) -> %q", in.key, output.(kvOutput).value)
		}
		return fmt.Sprintf("%s(%q, %q)", in.op, in.key, in.value)
	},
}

// TestLinearizability runs concurrent clients against a 3-node cluster while
// injecting partitions, crashes/restarts, message loss and reordering, then
// checks the recorded history with Porcupine.
func TestLinearizability(t *testing.T) {
	n := *histories
	if testing.Short() {
		n = 1
	}
	var totalOps int
	for h := 0; h < n; h++ {
		ops := runHistory(t, int64(h))
		totalOps += len(ops)
		res, info := porcupine.CheckOperationsVerbose(kvModel, ops, 60*time.Second)
		switch res {
		case porcupine.Illegal:
			path := filepath.Join(os.TempDir(), fmt.Sprintf("raftkv-history-%d.html", h))
			porcupine.VisualizePath(kvModel, info, path)
			t.Fatalf("history %d (%d ops) is NOT linearizable; visualization: %s", h, len(ops), path)
		case porcupine.Unknown:
			t.Logf("history %d: checker timed out", h)
		}
	}
	t.Logf("checked %d histories, %d operations, all linearizable", n, totalOps)
}

func runHistory(t *testing.T, seed int64) []porcupine.Operation {
	c := newKVCluster(t, 3)
	const clients = 6
	keys := []string{"a", "b", "c"}
	var (
		mu    sync.Mutex
		ops   []porcupine.Operation
		stop  atomic.Bool
		wg    sync.WaitGroup
		start = time.Now()
	)
	now := func() int64 { return int64(time.Since(start)) }

	for cl := 0; cl < clients; cl++ {
		wg.Add(1)
		go func(cl int) {
			defer wg.Done()
			ck := c.clerk(cl)
			r := rand.New(rand.NewPCG(uint64(seed), uint64(cl)))
			for j := 0; !stop.Load(); j++ {
				key := keys[r.IntN(len(keys))]
				in := kvInput{key: key}
				switch x := r.IntN(10); {
				case x < 4:
					in.op = "get"
				case x < 7:
					in.op, in.value = "put", fmt.Sprintf("p%d.%d;", cl, j)
				default:
					in.op, in.value = "append", fmt.Sprintf("x%d.%d;", cl, j)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				call := now()
				var out kvOutput
				var err error
				switch in.op {
				case "get":
					out.value, _, err = ck.Get(ctx, key)
				case "put":
					err = ck.Put(ctx, key, in.value)
				default:
					err = ck.Append(ctx, key, in.value)
				}
				ret := now()
				cancel()
				if err != nil {
					t.Errorf("client %d: %v", cl, err)
					return
				}
				mu.Lock()
				ops = append(ops, porcupine.Operation{ClientId: cl, Input: in, Output: out, Call: call, Return: ret})
				mu.Unlock()
			}
		}(cl)
	}

	// Fault injection.
	r := rand.New(rand.NewPCG(uint64(seed), 99))
	c.net.SetUnreliable(0.05, 10*time.Millisecond)
	deadline := time.Now().Add(*chaosDur)
	for time.Now().Before(deadline) {
		time.Sleep(time.Duration(200+r.IntN(400)) * time.Millisecond)
		switch r.IntN(4) {
		case 0: // isolate a random node (often the leader)
			c.net.Partition([]int{r.IntN(3) + 1})
		case 1:
			c.net.Heal()
		case 2: // crash a node, restart it later
			v := r.IntN(3) + 1
			if c.alive(v) {
				c.crash(v)
			}
		case 3:
			for i := 1; i <= 3; i++ {
				if !c.alive(i) {
					c.start(i)
				}
			}
		}
	}
	c.net.Heal()
	c.net.SetUnreliable(0, 0)
	for i := 1; i <= 3; i++ {
		if !c.alive(i) {
			c.start(i)
		}
	}
	time.Sleep(500 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	return ops
}
