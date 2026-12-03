// Package raft implements the Raft consensus algorithm: leader election, log
// replication, snapshots with log compaction, and ReadIndex for linearizable
// reads. It is transport- and storage-agnostic; see the transport package for
// the gRPC binding and the wal package for durable storage.
package raft

import (
	"context"
	"errors"

	"github.com/Raybeta1/raft-kv-store/wal"
)

// Entry, HardState and Snapshot are shared with the storage layer.
type (
	Entry     = wal.Entry
	HardState = wal.HardState
	Snapshot  = wal.Snapshot
)

// Storage is the durable state a Raft node needs. *wal.Storage implements it.
type Storage interface {
	// SetHardState durably records term and vote.
	SetHardState(HardState) error
	// Append buffers entries; an entry at an existing index truncates the
	// log from that index on.
	Append([]Entry) error
	// Sync makes all appended entries durable.
	Sync() error
	// SaveSnapshot writes the snapshot and compacts the log to remaining.
	SaveSnapshot(snap Snapshot, remaining []Entry, hs HardState) error
	Close() error
}

// Transport sends RPCs to peers.
type Transport interface {
	RequestVote(ctx context.Context, to int, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, to int, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, to int, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// Handler is the receiving side of Transport; *Node implements it.
type Handler interface {
	HandleRequestVote(*RequestVoteArgs) *RequestVoteReply
	HandleAppendEntries(*AppendEntriesArgs) *AppendEntriesReply
	HandleInstallSnapshot(*InstallSnapshotArgs) *InstallSnapshotReply
}

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  int
	LastLogIndex uint64
	LastLogTerm  uint64
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     int
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

type AppendEntriesReply struct {
	Term    uint64
	Success bool
	// Fast log backtracking: on a mismatch the follower reports the term of
	// the conflicting entry (0 if its log is too short) and the first index
	// it holds for that term.
	ConflictTerm  uint64
	ConflictIndex uint64
}

type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          int
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
}

type InstallSnapshotReply struct {
	Term uint64
}

// ApplyMsg is delivered on the apply channel for every committed entry, or
// when the state machine must be replaced by a snapshot.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte // nil for leader no-op entries
	CommandIndex uint64
	CommandTerm  uint64

	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex uint64
	SnapshotTerm  uint64
}

var (
	// ErrNotLeader means the node cannot serve the request as leader.
	ErrNotLeader = errors.New("raft: not leader")
	// ErrNoCommitInTerm means a fresh leader has not yet committed an entry
	// in its term, so it cannot know the commit index for ReadIndex. Retry.
	ErrNoCommitInTerm = errors.New("raft: leader has not committed in current term yet")
	// ErrStopped means the node was shut down.
	ErrStopped = errors.New("raft: stopped")
)

// Role is a node's current Raft role.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	default:
		return "leader"
	}
}
