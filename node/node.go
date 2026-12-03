// Package node assembles a complete KV server: WAL storage, Raft, the KV
// state machine, and the gRPC server.
package node

import (
	"fmt"
	"log/slog"
	"net"
	"time"

	"google.golang.org/grpc"

	pb "github.com/Raybeta1/raft-kv-store/api/raftkvpb"
	"github.com/Raybeta1/raft-kv-store/kv"
	"github.com/Raybeta1/raft-kv-store/raft"
	"github.com/Raybeta1/raft-kv-store/transport"
	"github.com/Raybeta1/raft-kv-store/wal"
)

// Config configures a node.
type Config struct {
	ID                int
	Peers             map[int]string // every member's address, including this node
	Listen            string         // listen address; defaults to Peers[ID]
	DataDir           string
	SnapshotThreshold int  // log entries before snapshotting; default 10000
	NoSync            bool // skip fsync (benchmarks only)
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
	Logger            *slog.Logger
}

// Node is a running server.
type Node struct {
	Raft  *raft.Node
	KV    *kv.Server
	grpc  *grpc.Server
	peers *transport.Peers
	lis   net.Listener
}

// Start opens storage, recovers state and starts serving.
func Start(cfg Config) (*Node, error) {
	if cfg.SnapshotThreshold == 0 {
		cfg.SnapshotThreshold = 10000
	}
	if cfg.Listen == "" {
		cfg.Listen = cfg.Peers[cfg.ID]
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	st, hs, snap, ents, err := wal.Open(cfg.DataDir, wal.Options{NoSync: cfg.NoSync})
	if err != nil {
		return nil, fmt.Errorf("open storage: %w", err)
	}
	lis, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		st.Close()
		return nil, err
	}
	var ids []int
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	peers := transport.NewPeers(cfg.Peers)
	applyCh := make(chan raft.ApplyMsg, 256)
	rcfg := raft.Config{
		ID: cfg.ID, Peers: ids, Transport: peers, Storage: st,
		HardState: hs, Snapshot: snap, Entries: ents, ApplyCh: applyCh,
		HeartbeatInterval: cfg.HeartbeatInterval, Logger: cfg.Logger,
	}
	if cfg.ElectionTimeout > 0 {
		rcfg.ElectionTimeoutMin, rcfg.ElectionTimeoutMax = cfg.ElectionTimeout, 2*cfg.ElectionTimeout
	}
	rf := raft.New(rcfg)
	srv := kv.NewServer(rf, applyCh, cfg.SnapshotThreshold)

	gs := grpc.NewServer(grpc.MaxRecvMsgSize(256<<20), grpc.MaxSendMsgSize(256<<20))
	pb.RegisterRaftServer(gs, &transport.RaftService{H: rf})
	pb.RegisterKVServer(gs, &transport.KVService{S: srv})
	go gs.Serve(lis)
	cfg.Logger.Info("node started", "id", cfg.ID, "addr", lis.Addr().String(), "recoveredEntries", len(ents),
		"snapshotIndex", snapIndex(snap), "term", hs.Term)
	return &Node{Raft: rf, KV: srv, grpc: gs, peers: peers, lis: lis}, nil
}

func snapIndex(s *wal.Snapshot) uint64 {
	if s == nil {
		return 0
	}
	return s.Index
}

// Addr is the address the node listens on.
func (n *Node) Addr() string { return n.lis.Addr().String() }

// Stop shuts the node down abruptly (in-flight requests fail), like a crash
// that leaves already-fsynced state intact.
func (n *Node) Stop() {
	n.grpc.Stop()
	n.KV.Stop()
	n.Raft.Stop()
	n.peers.Close()
}
