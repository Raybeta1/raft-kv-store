package kv

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Raybeta1/raft-kv-store/raft"
)

// NotLeaderError is returned when a request reached a non-leader. LeaderID is
// the node's best guess at the current leader (0 if unknown).
type NotLeaderError struct{ LeaderID int }

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("kv: not leader (leader hint: %d)", e.LeaderID)
}

// ErrLeadershipLost means the op's log slot was taken by another leader's
// entry. The op did not apply; the client should retry.
var ErrLeadershipLost = errors.New("kv: leadership lost before op committed")

// Server applies committed ops to an in-memory map.
type Server struct {
	rf                *raft.Node
	snapshotThreshold int

	mu          sync.Mutex
	appliedCond *sync.Cond
	data        map[string]string
	lastSeq     map[uint64]uint64 // client ID -> highest applied seq
	lastApplied uint64
	waiters     map[uint64]waiter

	stop chan struct{}
	done chan struct{}
}

type waiter struct {
	term uint64
	ch   chan bool // true if the op at the index was ours
}

type snapshotState struct {
	Data    map[string]string
	LastSeq map[uint64]uint64
}

// NewServer starts applying messages from applyCh. When the Raft log grows
// past snapshotThreshold entries (0 disables), the server snapshots its
// state so Raft can compact the log.
func NewServer(rf *raft.Node, applyCh <-chan raft.ApplyMsg, snapshotThreshold int) *Server {
	s := &Server{
		rf:                rf,
		snapshotThreshold: snapshotThreshold,
		data:              map[string]string{},
		lastSeq:           map[uint64]uint64{},
		waiters:           map[uint64]waiter{},
		stop:              make(chan struct{}),
		done:              make(chan struct{}),
	}
	s.appliedCond = sync.NewCond(&s.mu)
	go s.applyLoop(applyCh)
	return s
}

// Raft returns the underlying Raft node.
func (s *Server) Raft() *raft.Node { return s.rf }

// Stop stops the apply loop. Stop the Raft node separately.
func (s *Server) Stop() {
	select {
	case <-s.stop:
	default:
		close(s.stop)
	}
	<-s.done
	s.mu.Lock()
	for idx, w := range s.waiters {
		w.ch <- false
		delete(s.waiters, idx)
	}
	s.appliedCond.Broadcast()
	s.mu.Unlock()
}

func (s *Server) notLeader() error {
	return &NotLeaderError{LeaderID: s.rf.Status().LeaderID}
}

// Mutate replicates a write and waits until it is applied.
func (s *Server) Mutate(ctx context.Context, op Op) error {
	s.mu.Lock()
	idx, term, ok := s.rf.Start(op.encode())
	if !ok {
		s.mu.Unlock()
		return s.notLeader()
	}
	ch := make(chan bool, 1)
	if old, exists := s.waiters[idx]; exists {
		old.ch <- false
	}
	s.waiters[idx] = waiter{term: term, ch: ch}
	s.mu.Unlock()

	select {
	case ours := <-ch:
		if !ours {
			return ErrLeadershipLost
		}
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		if w, ok := s.waiters[idx]; ok && w.ch == ch {
			delete(s.waiters, idx)
		}
		s.mu.Unlock()
		return ctx.Err()
	case <-s.stop:
		return raft.ErrStopped
	}
}

// Get performs a linearizable read using ReadIndex.
func (s *Server) Get(ctx context.Context, key string) (string, bool, error) {
	var readIdx uint64
	for {
		idx, err := s.rf.ReadIndex(ctx)
		if err == nil {
			readIdx = idx
			break
		}
		if errors.Is(err, raft.ErrNotLeader) {
			return "", false, s.notLeader()
		}
		if !errors.Is(err, raft.ErrNoCommitInTerm) {
			return "", false, err
		}
		// New leader: wait briefly for its no-op to commit.
		select {
		case <-time.After(5 * time.Millisecond):
		case <-ctx.Done():
			return "", false, ctx.Err()
		}
	}

	stopWake := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		s.appliedCond.Broadcast()
		s.mu.Unlock()
	})
	defer stopWake()
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.lastApplied < readIdx {
		if err := ctx.Err(); err != nil {
			return "", false, err
		}
		select {
		case <-s.stop:
			return "", false, raft.ErrStopped
		default:
		}
		s.appliedCond.Wait()
	}
	v, ok := s.data[key]
	return v, ok, nil
}

func (s *Server) applyLoop(applyCh <-chan raft.ApplyMsg) {
	defer close(s.done)
	for {
		var m raft.ApplyMsg
		select {
		case m = <-applyCh:
		case <-s.stop:
			return
		}
		s.mu.Lock()
		switch {
		case m.SnapshotValid && m.SnapshotIndex > s.lastApplied:
			s.restore(m.Snapshot)
			s.lastApplied = m.SnapshotIndex
			for idx, w := range s.waiters {
				if idx <= m.SnapshotIndex {
					w.ch <- false
					delete(s.waiters, idx)
				}
			}
		case m.CommandValid && m.CommandIndex > s.lastApplied:
			if m.Command != nil {
				if op, err := decodeOp(m.Command); err == nil {
					s.apply(op)
				}
			}
			s.lastApplied = m.CommandIndex
			if w, ok := s.waiters[m.CommandIndex]; ok {
				w.ch <- w.term == m.CommandTerm
				delete(s.waiters, m.CommandIndex)
			}
		}
		s.appliedCond.Broadcast()

		var snap []byte
		snapIdx := s.lastApplied
		if s.snapshotThreshold > 0 && m.CommandValid && s.rf.LogSize() >= s.snapshotThreshold {
			snap = s.encodeState()
		}
		s.mu.Unlock()
		if snap != nil {
			s.rf.Snapshot(snapIdx, snap)
		}
	}
}

func (s *Server) apply(op Op) {
	if op.Seq <= s.lastSeq[op.ClientID] {
		return // duplicate of an already-applied retry
	}
	s.lastSeq[op.ClientID] = op.Seq
	switch op.Kind {
	case OpPut:
		s.data[op.Key] = op.Value
	case OpAppend:
		s.data[op.Key] += op.Value
	case OpDelete:
		delete(s.data, op.Key)
	}
}

func (s *Server) encodeState() []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snapshotState{Data: s.data, LastSeq: s.lastSeq}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (s *Server) restore(b []byte) {
	var st snapshotState
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&st); err != nil {
		panic(fmt.Sprintf("kv: corrupt snapshot: %v", err))
	}
	if st.Data == nil {
		st.Data = map[string]string{}
	}
	if st.LastSeq == nil {
		st.LastSeq = map[uint64]uint64{}
	}
	s.data, s.lastSeq = st.Data, st.LastSeq
}
