// Command kvserver runs one member of a Raft-replicated key-value cluster.
//
//	kvserver -id 1 -peers 1=localhost:7001,2=localhost:7002,3=localhost:7003 -data ./data/1
package main

import (
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Raybeta1/raft-kv-store/node"
	"github.com/Raybeta1/raft-kv-store/transport"
)

func main() {
	id := flag.Int("id", 0, "this node's ID (must appear in -peers)")
	peersFlag := flag.String("peers", "", "comma-separated id=host:port for every cluster member")
	listen := flag.String("listen", "", "listen address (default: this node's address from -peers)")
	dataDir := flag.String("data", "", "data directory for the WAL and snapshots")
	snapEvery := flag.Int("snapshot-threshold", 10000, "snapshot after this many log entries")
	election := flag.Duration("election-timeout", 300*time.Millisecond, "minimum election timeout")
	heartbeat := flag.Duration("heartbeat", 50*time.Millisecond, "leader heartbeat interval")
	debug := flag.Bool("debug", false, "verbose logging")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	peers, err := transport.ParsePeers(*peersFlag)
	if err != nil || *id == 0 || peers[*id] == "" || *dataDir == "" {
		log.Error("usage: kvserver -id N -peers 1=host:port,... -data DIR", "err", err)
		os.Exit(2)
	}
	n, err := node.Start(node.Config{ID: *id, Peers: peers, Listen: *listen, DataDir: *dataDir,
		SnapshotThreshold: *snapEvery, ElectionTimeout: *election, HeartbeatInterval: *heartbeat, Logger: log})
	if err != nil {
		log.Error("start failed", "err", err)
		os.Exit(1)
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Info("shutting down")
	n.Stop()
}
