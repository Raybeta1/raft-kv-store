// Command kvbench measures throughput, latency and leader-failover time.
//
// With -local (the default) it starts a 3-node cluster in-process, talking
// gRPC over loopback with real fsync'd WALs in a temp directory, so the
// failover test can kill the leader. With -peers it benchmarks an existing
// cluster (throughput only).
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/Raybeta1/raft-kv-store/node"
	"github.com/Raybeta1/raft-kv-store/raft"
	"github.com/Raybeta1/raft-kv-store/transport"
)

var (
	local     = flag.Bool("local", true, "start a 3-node cluster in-process")
	peersFlag = flag.String("peers", "", "benchmark an existing cluster instead (id=host:port,...)")
	clients   = flag.Int("clients", 64, "concurrent clients")
	duration  = flag.Duration("duration", 10*time.Second, "throughput phase length")
	readRatio = flag.Float64("read-ratio", 0.5, "fraction of operations that are reads")
	keys      = flag.Int("keys", 10000, "key space size")
	valueSize = flag.Int("value-size", 64, "value size in bytes")
	failovers = flag.Int("failovers", 5, "leader kills to measure (local only; 0 to skip)")
	noSync    = flag.Bool("nosync", false, "disable fsync (local only)")
)

func main() {
	flag.Parse()
	var cl *localCluster
	var peers map[int]string
	if *peersFlag != "" {
		var err error
		if peers, err = transport.ParsePeers(*peersFlag); err != nil {
			fatal(err)
		}
	} else if *local {
		cl = startLocal()
		defer cl.stop()
		peers = cl.addrs
		cl.waitLeader()
	}

	fmt.Printf("== throughput: %d clients, %v, %.0f%% reads, %dB values, fsync=%v\n",
		*clients, *duration, *readRatio*100, *valueSize, !*noSync)
	throughput(peers)

	if cl != nil && *failovers > 0 {
		fmt.Printf("\n== leader failover (%d runs)\n", *failovers)
		cl.failover(*failovers)
	}
}

func throughput(peers map[int]string) {
	value := make([]byte, *valueSize)
	for i := range value {
		value[i] = 'a' + byte(i%26)
	}
	var mu sync.Mutex
	var reads, writes []time.Duration
	errs := 0
	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()
	var wg sync.WaitGroup
	start := time.Now()
	for c := 0; c < *clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck, closeFn, err := transport.Dial(peers)
			if err != nil {
				fatal(err)
			}
			defer closeFn()
			var r, w []time.Duration
			e := 0
			for ctx.Err() == nil {
				key := fmt.Sprintf("key-%d", rand.IntN(*keys))
				t0 := time.Now()
				isRead := rand.Float64() < *readRatio
				if isRead {
					_, _, err = ck.Get(ctx, key)
				} else {
					err = ck.Put(ctx, key, string(value))
				}
				d := time.Since(t0)
				if err != nil {
					if ctx.Err() == nil {
						e++
					}
					continue
				}
				if isRead {
					r = append(r, d)
				} else {
					w = append(w, d)
				}
			}
			mu.Lock()
			reads, writes, errs = append(reads, r...), append(writes, w...), errs+e
			mu.Unlock()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	total := len(reads) + len(writes)
	fmt.Printf("ops: %d in %.1fs = %.0f ops/s (errors: %d)\n", total, elapsed.Seconds(), float64(total)/elapsed.Seconds(), errs)
	report("reads ", reads)
	report("writes", writes)
	report("all   ", append(reads, writes...))
}

func report(name string, ds []time.Duration) {
	if len(ds) == 0 {
		return
	}
	slices.Sort(ds)
	p := func(q float64) time.Duration { return ds[min(len(ds)-1, int(q*float64(len(ds))))] }
	fmt.Printf("%s n=%-8d p50=%-10v p95=%-10v p99=%-10v max=%v\n", name, len(ds),
		p(0.50).Round(time.Microsecond), p(0.95).Round(time.Microsecond), p(0.99).Round(time.Microsecond), ds[len(ds)-1].Round(time.Microsecond))
}

// ---- local cluster ----

type localCluster struct {
	dir   string
	addrs map[int]string
	mu    sync.Mutex
	nodes map[int]*node.Node
}

func startLocal() *localCluster {
	dir, err := os.MkdirTemp("", "kvbench")
	if err != nil {
		fatal(err)
	}
	c := &localCluster{dir: dir, addrs: map[int]string{}, nodes: map[int]*node.Node{}}
	for id := 1; id <= 3; id++ {
		c.addrs[id] = freeAddr()
	}
	for id := 1; id <= 3; id++ {
		c.start(id)
	}
	return c
}

func freeAddr() string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func (c *localCluster) start(id int) {
	n, err := node.Start(node.Config{ID: id, Peers: c.addrs, DataDir: filepath.Join(c.dir, fmt.Sprint(id)),
		NoSync: *noSync, SnapshotThreshold: 50000, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		fatal(err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
}

func (c *localCluster) stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, n := range c.nodes {
		n.Stop()
		delete(c.nodes, id)
	}
	os.RemoveAll(c.dir)
}

func (c *localCluster) leader() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var best int
	var term uint64
	for id, n := range c.nodes {
		if s := n.Raft.Status(); s.Role == raft.Leader && s.Term >= term {
			best, term = id, s.Term
		}
	}
	return best
}

func (c *localCluster) waitLeader() int {
	for {
		if l := c.leader(); l != 0 {
			return l
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// failover kills the leader while a client writes continuously and measures
// the client-visible outage: kill -> first write acknowledged afterwards.
func (c *localCluster) failover(runs int) {
	var results []time.Duration
	for i := 0; i < runs; i++ {
		ck, closeFn, err := transport.Dial(c.addrs)
		if err != nil {
			fatal(err)
		}
		ck.AttemptTimeout = 200 * time.Millisecond
		ctx := context.Background()
		if err := ck.Put(ctx, "warmup", "x"); err != nil {
			fatal(err)
		}
		old := c.waitLeader()
		c.mu.Lock()
		victim := c.nodes[old]
		delete(c.nodes, old)
		c.mu.Unlock()

		killed := time.Now()
		victim.Stop()
		if err := ck.Put(ctx, "after-failover", fmt.Sprint(i)); err != nil {
			fatal(err)
		}
		outage := time.Since(killed)
		results = append(results, outage)
		fmt.Printf("run %d: killed leader %d, new leader %d, write available again after %v\n",
			i+1, old, c.waitLeader(), outage.Round(time.Millisecond))
		closeFn()
		c.start(old) // rejoin and catch up before the next run
		time.Sleep(time.Second)
	}
	slices.Sort(results)
	fmt.Printf("failover: min=%v median=%v max=%v\n", results[0].Round(time.Millisecond),
		results[len(results)/2].Round(time.Millisecond), results[len(results)-1].Round(time.Millisecond))
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "kvbench:", err)
	os.Exit(1)
}
