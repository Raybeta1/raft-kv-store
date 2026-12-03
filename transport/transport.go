// Package transport binds Raft and the KV service to gRPC: a raft.Transport
// that calls peers, gRPC services for the Raft and KV APIs, and a
// kv.Endpoint for clients.
package transport

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "github.com/Raybeta1/raft-kv-store/api/raftkvpb"
	"github.com/Raybeta1/raft-kv-store/kv"
	"github.com/Raybeta1/raft-kv-store/raft"
)

const leaderTrailer = "x-leader-id"

// ---- conversions ----

func toPBEntries(es []raft.Entry) []*pb.Entry {
	out := make([]*pb.Entry, len(es))
	for i, e := range es {
		out[i] = &pb.Entry{Index: e.Index, Term: e.Term, Data: e.Data}
	}
	return out
}

func fromPBEntries(es []*pb.Entry) []raft.Entry {
	out := make([]raft.Entry, len(es))
	for i, e := range es {
		out[i] = raft.Entry{Index: e.Index, Term: e.Term}
		if len(e.Data) > 0 {
			out[i].Data = e.Data
		}
	}
	return out
}

// ---- outbound Raft RPCs ----

// Peers sends Raft RPCs over gRPC, keeping one connection per peer.
type Peers struct {
	addrs map[int]string
	mu    sync.Mutex
	conns map[int]*grpc.ClientConn
}

// NewPeers creates a transport for the given peer addresses (by node ID).
func NewPeers(addrs map[int]string) *Peers {
	return &Peers{addrs: addrs, conns: map[int]*grpc.ClientConn{}}
}

func (p *Peers) client(id int) (pb.RaftClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.conns[id]; ok {
		return pb.NewRaftClient(c), nil
	}
	addr, ok := p.addrs[id]
	if !ok {
		return nil, fmt.Errorf("transport: unknown peer %d", id)
	}
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(256<<20), grpc.MaxCallSendMsgSize(256<<20)))
	if err != nil {
		return nil, err
	}
	p.conns[id] = c
	return pb.NewRaftClient(c), nil
}

// Close closes all peer connections.
func (p *Peers) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, c := range p.conns {
		c.Close()
		delete(p.conns, id)
	}
}

func (p *Peers) RequestVote(ctx context.Context, to int, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	c, err := p.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.RequestVote(ctx, &pb.RequestVoteRequest{Term: a.Term, CandidateId: int32(a.CandidateID),
		LastLogIndex: a.LastLogIndex, LastLogTerm: a.LastLogTerm})
	if err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{Term: r.Term, VoteGranted: r.VoteGranted}, nil
}

func (p *Peers) AppendEntries(ctx context.Context, to int, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	c, err := p.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.AppendEntries(ctx, &pb.AppendEntriesRequest{Term: a.Term, LeaderId: int32(a.LeaderID),
		PrevLogIndex: a.PrevLogIndex, PrevLogTerm: a.PrevLogTerm, Entries: toPBEntries(a.Entries), LeaderCommit: a.LeaderCommit})
	if err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{Term: r.Term, Success: r.Success, ConflictTerm: r.ConflictTerm, ConflictIndex: r.ConflictIndex}, nil
}

func (p *Peers) InstallSnapshot(ctx context.Context, to int, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	c, err := p.client(to)
	if err != nil {
		return nil, err
	}
	r, err := c.InstallSnapshot(ctx, &pb.InstallSnapshotRequest{Term: a.Term, LeaderId: int32(a.LeaderID),
		LastIncludedIndex: a.LastIncludedIndex, LastIncludedTerm: a.LastIncludedTerm, Data: a.Data})
	if err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: r.Term}, nil
}

// ---- inbound services ----

// RaftService serves Raft RPCs for a node.
type RaftService struct {
	pb.UnimplementedRaftServer
	H raft.Handler
}

func (s *RaftService) RequestVote(_ context.Context, r *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	rep := s.H.HandleRequestVote(&raft.RequestVoteArgs{Term: r.Term, CandidateID: int(r.CandidateId),
		LastLogIndex: r.LastLogIndex, LastLogTerm: r.LastLogTerm})
	return &pb.RequestVoteResponse{Term: rep.Term, VoteGranted: rep.VoteGranted}, nil
}

func (s *RaftService) AppendEntries(_ context.Context, r *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	rep := s.H.HandleAppendEntries(&raft.AppendEntriesArgs{Term: r.Term, LeaderID: int(r.LeaderId),
		PrevLogIndex: r.PrevLogIndex, PrevLogTerm: r.PrevLogTerm, Entries: fromPBEntries(r.Entries), LeaderCommit: r.LeaderCommit})
	return &pb.AppendEntriesResponse{Term: rep.Term, Success: rep.Success, ConflictTerm: rep.ConflictTerm, ConflictIndex: rep.ConflictIndex}, nil
}

func (s *RaftService) InstallSnapshot(_ context.Context, r *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	rep := s.H.HandleInstallSnapshot(&raft.InstallSnapshotArgs{Term: r.Term, LeaderID: int(r.LeaderId),
		LastIncludedIndex: r.LastIncludedIndex, LastIncludedTerm: r.LastIncludedTerm, Data: r.Data})
	return &pb.InstallSnapshotResponse{Term: rep.Term}, nil
}

// KVService serves the client API.
type KVService struct {
	pb.UnimplementedKVServer
	S *kv.Server
}

func toStatus(ctx context.Context, err error) error {
	var nl *kv.NotLeaderError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &nl):
		grpc.SetTrailer(ctx, metadata.Pairs(leaderTrailer, strconv.Itoa(nl.LeaderID)))
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	default:
		return status.Error(codes.Unavailable, err.Error())
	}
}

func (s *KVService) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	v, ok, err := s.S.Get(ctx, r.Key)
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return &pb.GetResponse{Value: v, Found: ok}, nil
}

func (s *KVService) mutate(ctx context.Context, op kv.Op) (*pb.MutateResponse, error) {
	if err := s.S.Mutate(ctx, op); err != nil {
		return nil, toStatus(ctx, err)
	}
	return &pb.MutateResponse{}, nil
}

func (s *KVService) Put(ctx context.Context, r *pb.PutRequest) (*pb.MutateResponse, error) {
	return s.mutate(ctx, kv.Op{Kind: kv.OpPut, Key: r.Key, Value: r.Value, ClientID: r.ClientId, Seq: r.Seq})
}

func (s *KVService) Append(ctx context.Context, r *pb.PutRequest) (*pb.MutateResponse, error) {
	return s.mutate(ctx, kv.Op{Kind: kv.OpAppend, Key: r.Key, Value: r.Value, ClientID: r.ClientId, Seq: r.Seq})
}

func (s *KVService) Delete(ctx context.Context, r *pb.DeleteRequest) (*pb.MutateResponse, error) {
	return s.mutate(ctx, kv.Op{Kind: kv.OpDelete, Key: r.Key, ClientID: r.ClientId, Seq: r.Seq})
}

func (s *KVService) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	st := s.S.Raft().Status()
	return &pb.StatusResponse{Id: int32(st.ID), Term: st.Term, Role: st.Role.String(), LeaderId: int32(st.LeaderID),
		CommitIndex: st.CommitIndex, LastApplied: st.LastApplied, LastIndex: st.LastIndex, SnapshotIndex: st.SnapIndex}, nil
}

// ---- client side ----

// Endpoint is a kv.Endpoint backed by a gRPC connection.
type Endpoint struct {
	C pb.KVClient
}

func fromStatus(err error, md metadata.MD) error {
	if status.Code(err) == codes.FailedPrecondition {
		id := 0
		if v := md.Get(leaderTrailer); len(v) > 0 {
			id, _ = strconv.Atoi(v[0])
		}
		return &kv.NotLeaderError{LeaderID: id}
	}
	return err
}

func (e Endpoint) Get(ctx context.Context, key string) (string, bool, error) {
	var md metadata.MD
	r, err := e.C.Get(ctx, &pb.GetRequest{Key: key}, grpc.Trailer(&md))
	if err != nil {
		return "", false, fromStatus(err, md)
	}
	return r.Value, r.Found, nil
}

func (e Endpoint) Mutate(ctx context.Context, op kv.Op) error {
	var md metadata.MD
	var err error
	switch op.Kind {
	case kv.OpPut:
		_, err = e.C.Put(ctx, &pb.PutRequest{Key: op.Key, Value: op.Value, ClientId: op.ClientID, Seq: op.Seq}, grpc.Trailer(&md))
	case kv.OpAppend:
		_, err = e.C.Append(ctx, &pb.PutRequest{Key: op.Key, Value: op.Value, ClientId: op.ClientID, Seq: op.Seq}, grpc.Trailer(&md))
	case kv.OpDelete:
		_, err = e.C.Delete(ctx, &pb.DeleteRequest{Key: op.Key, ClientId: op.ClientID, Seq: op.Seq}, grpc.Trailer(&md))
	default:
		return fmt.Errorf("transport: unknown op %v", op.Kind)
	}
	return fromStatus(err, md)
}

// Dial connects to every server and returns a Clerk plus a close function.
func Dial(addrs map[int]string) (*kv.Clerk, func(), error) {
	eps := map[int]kv.Endpoint{}
	var conns []*grpc.ClientConn
	closeAll := func() {
		for _, c := range conns {
			c.Close()
		}
	}
	for id, addr := range addrs {
		c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			closeAll()
			return nil, nil, err
		}
		conns = append(conns, c)
		eps[id] = Endpoint{C: pb.NewKVClient(c)}
	}
	return kv.NewClerk(eps), closeAll, nil
}

// ParsePeers parses "1=host:port,2=host:port,...".
func ParsePeers(s string) (map[int]string, error) {
	out := map[int]string{}
	for _, part := range splitNonEmpty(s, ',') {
		kv := splitNonEmpty(part, '=')
		if len(kv) != 2 {
			return nil, fmt.Errorf("bad peer %q, want id=host:port", part)
		}
		id, err := strconv.Atoi(kv[0])
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("bad peer id %q", kv[0])
		}
		out[id] = kv[1]
	}
	if len(out) == 0 {
		return nil, errors.New("no peers given")
	}
	return out, nil
}

func splitNonEmpty(s string, sep byte) []string {
	var out []string
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == sep {
			if i > start {
				out = append(out, s[start:i])
			}
			start = i + 1
		}
	}
	return out
}
