// Command kvctl is a CLI client for the cluster.
//
//	kvctl -peers 1=localhost:7001,2=localhost:7002,3=localhost:7003 put greeting hello
//	kvctl -peers ... get greeting
//	kvctl -peers ... status
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/Raybeta1/raft-kv-store/api/raftkvpb"
	"github.com/Raybeta1/raft-kv-store/transport"
)

func main() {
	peersFlag := flag.String("peers", "1=localhost:7001,2=localhost:7002,3=localhost:7003", "cluster members")
	timeout := flag.Duration("timeout", 10*time.Second, "overall timeout")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: kvctl [-peers ...] get KEY | put KEY VALUE | append KEY VALUE | delete KEY | status")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}
	peers, err := transport.ParsePeers(*peersFlag)
	if err != nil {
		fail(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	if args[0] == "status" {
		for id := 1; id <= len(peers)+10; id++ {
			addr, ok := peers[id]
			if !ok {
				continue
			}
			c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				fail(err)
			}
			sctx, scancel := context.WithTimeout(ctx, time.Second)
			st, err := pb.NewKVClient(c).Status(sctx, &pb.StatusRequest{})
			scancel()
			c.Close()
			if err != nil {
				fmt.Printf("node %d (%s): unreachable\n", id, addr)
				continue
			}
			fmt.Printf("node %d (%s): %-9s term=%d leader=%d commit=%d applied=%d last=%d snapshot=%d\n",
				id, addr, st.Role, st.Term, st.LeaderId, st.CommitIndex, st.LastApplied, st.LastIndex, st.SnapshotIndex)
		}
		return
	}

	ck, closeFn, err := transport.Dial(peers)
	if err != nil {
		fail(err)
	}
	defer closeFn()
	switch {
	case args[0] == "get" && len(args) == 2:
		v, ok, err := ck.Get(ctx, args[1])
		if err != nil {
			fail(err)
		}
		if !ok {
			fmt.Fprintln(os.Stderr, "(not found)")
			os.Exit(1)
		}
		fmt.Println(v)
	case args[0] == "put" && len(args) == 3:
		err = ck.Put(ctx, args[1], args[2])
	case args[0] == "append" && len(args) == 3:
		err = ck.Append(ctx, args[1], args[2])
	case args[0] == "delete" && len(args) == 2:
		err = ck.Delete(ctx, args[1])
	default:
		flag.Usage()
		os.Exit(2)
	}
	if err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
