package raft

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// Config configures a Node.
type Config struct {
	ID    int   // this node's ID (> 0)
	Peers []int // IDs of every cluster member, including ID

	Transport Transport
	Storage   Storage
	// Recovered state from storage (as returned by wal.Open).
	HardState HardState
	Snapshot  *Snapshot
	Entries   []Entry

	// ApplyCh receives committed entries and snapshots, in order.
	ApplyCh chan<- ApplyMsg

	ElectionTimeoutMin time.Duration // default 300ms
	ElectionTimeoutMax time.Duration // default 600ms
	HeartbeatInterval  time.Duration // default 50ms
	RPCTimeout         time.Duration // default 200ms
	MaxBatch           int           // max entries per AppendEntries, default 1024

	Logger *slog.Logger
}

// Node is a single Raft peer.
type Node struct {
	mu    sync.Mutex
	cfg   Config
	id    int
	peers []int // other members
	log   *slog.Logger

	// persistent
	term     uint64
	votedFor int
	entries  []Entry // entries[0] is a sentinel holding the snapshot index/term
	snapData []byte

	// volatile
	role             Role
	leaderID         int
	commitIndex      uint64
	lastApplied      uint64
	electionDeadline time.Time
	pendingSnapshot  *ApplyMsg

	// leader
	nextIndex     map[int]uint64
	matchIndex    map[int]uint64
	durableIndex  uint64 // highest index fsynced locally while leader
	nextHeartbeat time.Time
	hbSeq         uint64         // incremented for every ReadIndex/heartbeat round
	ackSeq        map[int]uint64 // highest hbSeq each peer acknowledged this term

	replTrigger map[int]chan struct{}
	syncTrigger chan struct{}
	applyCond   *sync.Cond
	readCond    *sync.Cond

	killed atomic.Bool
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates and starts a Raft node from recovered state.
func New(cfg Config) *Node {
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 300 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax <= cfg.ElectionTimeoutMin {
		cfg.ElectionTimeoutMax = 2 * cfg.ElectionTimeoutMin
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 50 * time.Millisecond
	}
	if cfg.RPCTimeout == 0 {
		cfg.RPCTimeout = 200 * time.Millisecond
	}
	if cfg.MaxBatch == 0 {
		cfg.MaxBatch = 1024
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	rf := &Node{
		cfg:         cfg,
		id:          cfg.ID,
		log:         cfg.Logger.With("node", cfg.ID),
		term:        cfg.HardState.Term,
		votedFor:    int(cfg.HardState.VotedFor),
		role:        Follower,
		nextIndex:   map[int]uint64{},
		matchIndex:  map[int]uint64{},
		ackSeq:      map[int]uint64{},
		replTrigger: map[int]chan struct{}{},
		syncTrigger: make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readCond = sync.NewCond(&rf.mu)
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			rf.peers = append(rf.peers, p)
			rf.replTrigger[p] = make(chan struct{}, 1)
		}
	}

	sentinel := Entry{}
	if s := cfg.Snapshot; s != nil {
		sentinel = Entry{Index: s.Index, Term: s.Term}
		rf.snapData = s.Data
		rf.commitIndex = s.Index
		rf.pendingSnapshot = &ApplyMsg{SnapshotValid: true, Snapshot: s.Data, SnapshotIndex: s.Index, SnapshotTerm: s.Term}
	}
	rf.entries = append([]Entry{sentinel}, cfg.Entries...)
	rf.resetElectionTimer()

	rf.wg.Add(3 + len(rf.peers))
	go rf.ticker()
	go rf.applier()
	go rf.syncLoop()
	for _, p := range rf.peers {
		go rf.replicator(p)
	}
	return rf
}

// ---- log helpers (call with mu held) ----

func (rf *Node) snapIndex() uint64 { return rf.entries[0].Index }
func (rf *Node) lastIndex() uint64 { return rf.entries[len(rf.entries)-1].Index }
func (rf *Node) lastTerm() uint64  { return rf.entries[len(rf.entries)-1].Term }

// termAt returns the term of the entry at index i, if it is in the log.
func (rf *Node) termAt(i uint64) (uint64, bool) {
	if i < rf.snapIndex() || i > rf.lastIndex() {
		return 0, false
	}
	return rf.entries[i-rf.snapIndex()].Term, true
}

func (rf *Node) quorum() int { return (len(rf.peers)+1)/2 + 1 }

func (rf *Node) resetElectionTimer() {
	lo, hi := rf.cfg.ElectionTimeoutMin, rf.cfg.ElectionTimeoutMax
	rf.electionDeadline = time.Now().Add(lo + time.Duration(rand.Int64N(int64(hi-lo))))
}

// must stops the process on a storage failure: continuing after a failed
// fsync could violate Raft's safety guarantees. Errors after Stop are ignored.
func (rf *Node) must(err error) {
	if err != nil && !rf.killed.Load() {
		panic(fmt.Sprintf("raft node %d: storage failure: %v", rf.id, err))
	}
}

func (rf *Node) persistHardState() {
	rf.must(rf.cfg.Storage.SetHardState(HardState{Term: rf.term, VotedFor: int64(rf.votedFor)}))
}

// ---- public API ----

// Status reports the node's view of the cluster.
type Status struct {
	ID          int
	Term        uint64
	Role        Role
	LeaderID    int
	CommitIndex uint64
	LastApplied uint64
	LastIndex   uint64
	SnapIndex   uint64
}

func (rf *Node) Status() Status {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return Status{rf.id, rf.term, rf.role, rf.leaderID, rf.commitIndex, rf.lastApplied, rf.lastIndex(), rf.snapIndex()}
}

// Start proposes a command. It returns the index and term the command will
// occupy if it commits, and whether this node believes it is the leader.
func (rf *Node) Start(cmd []byte) (index, term uint64, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != Leader || rf.killed.Load() {
		return 0, 0, false
	}
	e := rf.appendLocal(cmd)
	for _, p := range rf.peers {
		rf.trigger(p)
	}
	return e.Index, e.Term, true
}

func (rf *Node) appendLocal(cmd []byte) Entry {
	e := Entry{Index: rf.lastIndex() + 1, Term: rf.term, Data: cmd}
	rf.entries = append(rf.entries, e)
	rf.must(rf.cfg.Storage.Append([]Entry{e}))
	select {
	case rf.syncTrigger <- struct{}{}:
	default:
	}
	return e
}

// ReadIndex implements the ReadIndex protocol (Raft thesis §6.4): it records
// the current commit index, then confirms with a heartbeat round that this
// node is still leader. Once the state machine has applied the returned
// index, a read reflects every write that completed before ReadIndex was
// called. A deposed leader cannot get a quorum of acknowledgements, so it
// cannot serve stale data.
func (rf *Node) ReadIndex(ctx context.Context) (uint64, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != Leader {
		return 0, ErrNotLeader
	}
	if t, _ := rf.termAt(rf.commitIndex); t != rf.term {
		return 0, ErrNoCommitInTerm
	}
	readIdx, term := rf.commitIndex, rf.term
	if len(rf.peers) == 0 {
		return readIdx, nil
	}
	rf.hbSeq++
	target := rf.hbSeq
	for _, p := range rf.peers {
		rf.trigger(p)
	}
	stop := context.AfterFunc(ctx, func() {
		rf.mu.Lock()
		rf.readCond.Broadcast()
		rf.mu.Unlock()
	})
	defer stop()
	for {
		if rf.role != Leader || rf.term != term {
			return 0, ErrNotLeader
		}
		if rf.killed.Load() {
			return 0, ErrStopped
		}
		acks := 1
		for _, p := range rf.peers {
			if rf.ackSeq[p] >= target {
				acks++
			}
		}
		if acks >= rf.quorum() {
			return readIdx, nil
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		rf.readCond.Wait()
	}
}

// Snapshot tells Raft that the application has captured its state up to and
// including index, so the log up to there can be discarded.
func (rf *Node) Snapshot(index uint64, data []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed.Load() || index <= rf.snapIndex() || index > rf.lastApplied {
		return
	}
	term, _ := rf.termAt(index)
	remaining := append([]Entry(nil), rf.entries[index-rf.snapIndex()+1:]...)
	rf.entries = append([]Entry{{Index: index, Term: term}}, remaining...)
	rf.snapData = data
	rf.must(rf.cfg.Storage.SaveSnapshot(Snapshot{Index: index, Term: term, Data: data}, remaining,
		HardState{Term: rf.term, VotedFor: int64(rf.votedFor)}))
	rf.log.Debug("snapshot taken", "index", index)
}

// LogSize is the number of entries since the last snapshot.
func (rf *Node) LogSize() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return len(rf.entries) - 1
}

// Stop shuts the node down. Its storage is closed; unsynced writes are lost
// exactly as in a crash.
func (rf *Node) Stop() {
	if rf.killed.Swap(true) {
		return
	}
	close(rf.stopCh)
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.readCond.Broadcast()
	rf.mu.Unlock()
	rf.wg.Wait()
	rf.mu.Lock()
	rf.cfg.Storage.Close()
	rf.mu.Unlock()
}

// ---- role transitions (mu held) ----

func (rf *Node) becomeFollower(term uint64, leader int) {
	if term > rf.term {
		rf.term = term
		rf.votedFor = 0
		rf.persistHardState()
	}
	if rf.role != Follower {
		rf.log.Info("became follower", "term", rf.term)
	}
	rf.role = Follower
	rf.leaderID = leader
	rf.readCond.Broadcast()
}

func (rf *Node) becomeLeader() {
	rf.role = Leader
	rf.leaderID = rf.id
	rf.durableIndex = 0
	for _, p := range rf.peers {
		rf.nextIndex[p] = rf.lastIndex() + 1
		rf.matchIndex[p] = 0
		rf.ackSeq[p] = 0
	}
	rf.log.Info("became leader", "term", rf.term, "lastIndex", rf.lastIndex())
	// Commit a no-op so entries from earlier terms commit and ReadIndex has
	// a commit point in this term.
	rf.appendLocal(nil)
	rf.broadcastHeartbeat()
}

func (rf *Node) startElection() {
	rf.role = Candidate
	rf.term++
	rf.votedFor = rf.id
	rf.leaderID = 0
	rf.persistHardState()
	rf.resetElectionTimer()
	term := rf.term
	rf.log.Info("starting election", "term", term)
	args := &RequestVoteArgs{Term: term, CandidateID: rf.id, LastLogIndex: rf.lastIndex(), LastLogTerm: rf.lastTerm()}
	votes := 1
	if votes >= rf.quorum() {
		rf.becomeLeader()
		return
	}
	for _, p := range rf.peers {
		go func(p int) {
			ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout)
			defer cancel()
			reply, err := rf.cfg.Transport.RequestVote(ctx, p, args)
			if err != nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.killed.Load() {
				return
			}
			if reply.Term > rf.term {
				rf.becomeFollower(reply.Term, 0)
				return
			}
			if rf.role != Candidate || rf.term != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes >= rf.quorum() {
				rf.becomeLeader()
			}
		}(p)
	}
}

func (rf *Node) broadcastHeartbeat() {
	rf.hbSeq++
	rf.nextHeartbeat = time.Now().Add(rf.cfg.HeartbeatInterval)
	for _, p := range rf.peers {
		rf.trigger(p)
	}
}

func (rf *Node) trigger(p int) {
	select {
	case rf.replTrigger[p] <- struct{}{}:
	default:
	}
}

// advanceCommit moves commitIndex to the highest current-term index stored
// durably on a quorum (Raft §5.3, §5.4.2).
func (rf *Node) advanceCommit() {
	for n := rf.lastIndex(); n > rf.commitIndex; n-- {
		if t, _ := rf.termAt(n); t != rf.term {
			break // earlier-term entries commit only indirectly
		}
		count := 0
		if rf.durableIndex >= n {
			count++
		}
		for _, p := range rf.peers {
			if rf.matchIndex[p] >= n {
				count++
			}
		}
		if count >= rf.quorum() {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			return
		}
	}
}

// ---- background goroutines ----

func (rf *Node) ticker() {
	defer rf.wg.Done()
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-rf.stopCh:
			return
		case <-t.C:
		}
		rf.mu.Lock()
		now := time.Now()
		if rf.role == Leader {
			if now.After(rf.nextHeartbeat) {
				rf.broadcastHeartbeat()
			}
		} else if now.After(rf.electionDeadline) {
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

// syncLoop implements group commit on the leader: Start only buffers the
// entry, and this loop fsyncs batches of entries and then counts the leader
// itself towards the commit quorum.
func (rf *Node) syncLoop() {
	defer rf.wg.Done()
	for {
		select {
		case <-rf.stopCh:
			return
		case <-rf.syncTrigger:
		}
		rf.mu.Lock()
		target, term := rf.lastIndex(), rf.term
		rf.mu.Unlock()

		rf.must(rf.cfg.Storage.Sync())

		rf.mu.Lock()
		if rf.role == Leader && rf.term == term && target > rf.durableIndex {
			rf.durableIndex = target
			rf.advanceCommit()
		}
		rf.mu.Unlock()
	}
}

func (rf *Node) replicator(p int) {
	defer rf.wg.Done()
	for {
		select {
		case <-rf.stopCh:
			return
		case <-rf.replTrigger[p]:
		}
		rf.replicateOnce(p)
	}
}

func (rf *Node) replicateOnce(p int) {
	rf.mu.Lock()
	if rf.role != Leader || rf.killed.Load() {
		rf.mu.Unlock()
		return
	}
	term, seq := rf.term, rf.hbSeq
	next := rf.nextIndex[p]
	if next <= rf.snapIndex() {
		args := &InstallSnapshotArgs{Term: term, LeaderID: rf.id,
			LastIncludedIndex: rf.snapIndex(), LastIncludedTerm: rf.entries[0].Term, Data: rf.snapData}
		rf.mu.Unlock()
		rf.sendSnapshot(p, args, seq)
		return
	}
	prev := next - 1
	prevTerm, _ := rf.termAt(prev)
	end := min(rf.lastIndex(), prev+uint64(rf.cfg.MaxBatch))
	ents := append([]Entry(nil), rf.entries[next-rf.snapIndex():end-rf.snapIndex()+1]...)
	args := &AppendEntriesArgs{Term: term, LeaderID: rf.id, PrevLogIndex: prev, PrevLogTerm: prevTerm,
		Entries: ents, LeaderCommit: rf.commitIndex}
	rf.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout)
	reply, err := rf.cfg.Transport.AppendEntries(ctx, p, args)
	cancel()
	if err != nil {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed.Load() {
		return
	}
	if reply.Term > rf.term {
		rf.becomeFollower(reply.Term, 0)
		return
	}
	if rf.role != Leader || rf.term != term {
		return
	}
	rf.ack(p, seq)
	if reply.Success {
		match := prev + uint64(len(ents))
		if match > rf.matchIndex[p] {
			rf.matchIndex[p] = match
			rf.advanceCommit()
		}
		rf.nextIndex[p] = max(rf.nextIndex[p], match+1)
		if rf.nextIndex[p] <= rf.lastIndex() {
			rf.trigger(p)
		}
		return
	}
	// Log mismatch: jump back using the follower's conflict hint.
	next = reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		for i := rf.lastIndex(); i > rf.snapIndex(); i-- {
			if t, _ := rf.termAt(i); t == reply.ConflictTerm {
				next = i + 1
				break
			} else if t < reply.ConflictTerm {
				break
			}
		}
	}
	rf.nextIndex[p] = max(1, min(next, rf.lastIndex()+1))
	rf.trigger(p)
}

func (rf *Node) sendSnapshot(p int, args *InstallSnapshotArgs, seq uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*rf.cfg.RPCTimeout)
	reply, err := rf.cfg.Transport.InstallSnapshot(ctx, p, args)
	cancel()
	if err != nil {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed.Load() {
		return
	}
	if reply.Term > rf.term {
		rf.becomeFollower(reply.Term, 0)
		return
	}
	if rf.role != Leader || rf.term != args.Term {
		return
	}
	rf.ack(p, seq)
	rf.matchIndex[p] = max(rf.matchIndex[p], args.LastIncludedIndex)
	rf.nextIndex[p] = max(rf.nextIndex[p], args.LastIncludedIndex+1)
	rf.trigger(p)
}

func (rf *Node) ack(p int, seq uint64) {
	if seq > rf.ackSeq[p] {
		rf.ackSeq[p] = seq
		rf.readCond.Broadcast()
	}
}

// applier delivers committed entries (and installed snapshots) in order.
func (rf *Node) applier() {
	defer rf.wg.Done()
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.killed.Load() {
		if snap := rf.pendingSnapshot; snap != nil {
			rf.pendingSnapshot = nil
			if snap.SnapshotIndex > rf.lastApplied {
				rf.mu.Unlock()
				ok := rf.deliver(*snap)
				rf.mu.Lock()
				if !ok {
					return
				}
				rf.lastApplied = max(rf.lastApplied, snap.SnapshotIndex)
			}
			continue
		}
		if rf.lastApplied < rf.commitIndex && rf.lastApplied >= rf.snapIndex() {
			from, to := rf.lastApplied+1, rf.commitIndex
			batch := append([]Entry(nil), rf.entries[from-rf.snapIndex():to-rf.snapIndex()+1]...)
			rf.mu.Unlock()
			for _, e := range batch {
				if !rf.deliver(ApplyMsg{CommandValid: true, Command: e.Data, CommandIndex: e.Index, CommandTerm: e.Term}) {
					rf.mu.Lock()
					return
				}
			}
			rf.mu.Lock()
			rf.lastApplied = max(rf.lastApplied, to)
			continue
		}
		rf.applyCond.Wait()
	}
}

func (rf *Node) deliver(m ApplyMsg) bool {
	select {
	case rf.cfg.ApplyCh <- m:
		return true
	case <-rf.stopCh:
		return false
	}
}

// ---- RPC handlers ----

func (rf *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply := &RequestVoteReply{Term: rf.term}
	if rf.killed.Load() || args.Term < rf.term {
		return reply
	}
	if args.Term > rf.term {
		rf.becomeFollower(args.Term, 0)
	}
	reply.Term = rf.term
	upToDate := args.LastLogTerm > rf.lastTerm() ||
		(args.LastLogTerm == rf.lastTerm() && args.LastLogIndex >= rf.lastIndex())
	if (rf.votedFor == 0 || rf.votedFor == args.CandidateID) && upToDate {
		if rf.votedFor != args.CandidateID {
			rf.votedFor = args.CandidateID
			rf.persistHardState()
		}
		rf.resetElectionTimer()
		reply.VoteGranted = true
	}
	return reply
}

func (rf *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply := &AppendEntriesReply{Term: rf.term}
	if rf.killed.Load() || args.Term < rf.term {
		return reply
	}
	if args.Term > rf.term || rf.role != Follower {
		rf.becomeFollower(args.Term, args.LeaderID)
	}
	rf.leaderID = args.LeaderID
	reply.Term = rf.term
	rf.resetElectionTimer()

	prev, prevTerm, ents := args.PrevLogIndex, args.PrevLogTerm, args.Entries
	if prev < rf.snapIndex() {
		// Everything up to the snapshot is committed and matches; skip it.
		skip := rf.snapIndex() - prev
		if uint64(len(ents)) <= skip {
			ents = nil
		} else {
			ents = ents[skip:]
		}
		prev, prevTerm = rf.snapIndex(), rf.entries[0].Term
	}
	if prev > rf.lastIndex() {
		reply.ConflictIndex = rf.lastIndex() + 1
		return reply
	}
	if t, _ := rf.termAt(prev); t != prevTerm {
		reply.ConflictTerm = t
		i := prev
		for i > rf.snapIndex()+1 {
			if pt, _ := rf.termAt(i - 1); pt != t {
				break
			}
			i--
		}
		reply.ConflictIndex = i
		return reply
	}

	// Find the first entry we don't already have (or that conflicts).
	var newEnts []Entry
	for i, e := range ents {
		if e.Index > rf.lastIndex() {
			newEnts = ents[i:]
			break
		}
		if t, _ := rf.termAt(e.Index); t != e.Term {
			rf.entries = rf.entries[:e.Index-rf.snapIndex()]
			newEnts = ents[i:]
			break
		}
	}
	if len(newEnts) > 0 {
		rf.entries = append(rf.entries, newEnts...)
		rf.must(rf.cfg.Storage.Append(newEnts))
		// Durable before we acknowledge.
		rf.must(rf.cfg.Storage.Sync())
	}
	lastNew := prev + uint64(len(ents))
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, lastNew)
		rf.applyCond.Broadcast()
	}
	reply.Success = true
	return reply
}

func (rf *Node) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply := &InstallSnapshotReply{Term: rf.term}
	if rf.killed.Load() || args.Term < rf.term {
		return reply
	}
	if args.Term > rf.term || rf.role != Follower {
		rf.becomeFollower(args.Term, args.LeaderID)
	}
	rf.leaderID = args.LeaderID
	reply.Term = rf.term
	rf.resetElectionTimer()

	idx := args.LastIncludedIndex
	if idx <= rf.commitIndex || idx <= rf.snapIndex() {
		return reply // we already have everything in it
	}
	var remaining []Entry
	if t, ok := rf.termAt(idx); ok && t == args.LastIncludedTerm {
		remaining = append([]Entry(nil), rf.entries[idx-rf.snapIndex()+1:]...)
	}
	rf.entries = append([]Entry{{Index: idx, Term: args.LastIncludedTerm}}, remaining...)
	rf.snapData = args.Data
	rf.must(rf.cfg.Storage.SaveSnapshot(Snapshot{Index: idx, Term: args.LastIncludedTerm, Data: args.Data},
		remaining, HardState{Term: rf.term, VotedFor: int64(rf.votedFor)}))
	rf.commitIndex = idx
	rf.pendingSnapshot = &ApplyMsg{SnapshotValid: true, Snapshot: args.Data, SnapshotIndex: idx, SnapshotTerm: args.LastIncludedTerm}
	rf.applyCond.Broadcast()
	rf.log.Info("installed snapshot", "index", idx)
	return reply
}
