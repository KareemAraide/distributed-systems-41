package consensus

import (
	"context"
	"log"
	"time"

	pb "github.com/KareemAraide/distributed-systems-41/gen/paxos/v1"
	logpb "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// deliver only sees decisions in instance order. Number the first occurrence
// of each reference here, never in the order that RPCs happened to arrive.
func (s *Server) deliver(v *pb.Value) {
	ref := rlog.Ref(v.Command, v.CommandId)
	k := string(ref.Value)
	if s.committed[k] != 0 {
		return
	}
	i := uint64(len(s.entries)) + 1
	s.entries = append(s.entries, &logpb.Entry{Command: v.Command, CommandId: v.CommandId, Ref: ref, Index: i})
	s.committed[k] = i
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *Server) TryAppend(ctx context.Context, r *logpb.TryAppendRequest) (*logpb.TryAppendResponse, error) {
	return s.append(ctx, r, true)
}
func (s *Server) Forward(ctx context.Context, r *logpb.TryAppendRequest) (*logpb.TryAppendResponse, error) {
	return s.append(ctx, r, false)
}
func (s *Server) append(ctx context.Context, r *logpb.TryAppendRequest, forward bool) (*logpb.TryAppendResponse, error) {
	if len(r.GetCommandId()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "missing command ID")
	}
	if !s.active.Load() || s.ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "inactive")
	}
	ref := rlog.Ref(r.Command, r.CommandId)
	k := string(ref.Value)
	reply := &logpb.TryAppendResponse{Ref: ref}
	s.mu.Lock()
	if i := s.committed[k]; i > 0 {
		s.mu.Unlock()
		reply.Status = &logpb.TryAppendResponse_AlreadyCommitted_{AlreadyCommitted: &logpb.TryAppendResponse_AlreadyCommitted{Index: i}}
		return reply, nil
	}
	leader := s.omega.Leader()
	if leader != s.id {
		s.mu.Unlock()
		if forward && leader >= 0 {
			if c, err := s.peer(leader); err == nil {
				return c.Forward(ctx, r)
			}
		}
		return nil, status.Error(codes.Unavailable, "leader changing")
	}
	defer s.mu.Unlock()
	if !s.pending[k] {
		select {
		case s.queue <- &pb.Value{Command: r.Command, CommandId: r.CommandId}:
			s.pending[k] = true
		default:
			return nil, status.Error(codes.Unavailable, "proposal queue full")
		}
	}
	reply.Status = &logpb.TryAppendResponse_Accepted_{Accepted: &logpb.TryAppendResponse_Accepted{}}
	return reply, nil
}

// Serial admission preserves sequential submits. A competing proposer may win
// an instance, so keep trying until our reference appears in the prefix.
func (s *Server) run() {
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case v := <-s.queue:
			key := string(rlog.Ref(v.Command, v.CommandId).Value)
			s.proposePending(key, v)
			s.mu.Lock()
			delete(s.pending, key)
			s.mu.Unlock()
		case <-tick.C:
			// Also finish a partially accepted suffix when there are no new writes.
			s.proposePending("", nil)
		}
	}
}

func (s *Server) proposePending(key string, v *pb.Value) {
	for s.ctx.Err() == nil && s.omega.Leader() == s.id {
		s.mu.Lock()
		slot, done := s.prefix, s.committed[key] > 0
		s.mu.Unlock()
		if done || (v == nil && slot >= max(s.high.Load(), s.disk.high())) {
			return
		}
		ctx, cancel := context.WithTimeout(s.ctx, 900*time.Millisecond)
		_, err := s.Propose(ctx, slot, v)
		cancel()
		if err != nil && s.ctx.Err() == nil {
			log.Printf("instance %d: %v", slot, err)
			time.Sleep(50 * time.Millisecond)
		}
	}
}

func (s *Server) Index() uint64 { s.mu.Lock(); defer s.mu.Unlock(); return uint64(len(s.entries)) }
func (s *Server) Status(context.Context, *logpb.StatusRequest) (*logpb.StatusResponse, error) {
	return &logpb.StatusResponse{CommitIndex: s.Index()}, nil
}

func (s *Server) Listen(r *logpb.ListenRequest, stream grpc.ServerStreamingServer[logpb.ListenResponse]) error {
	last := r.GetLast()
	if r.Last == nil {
		last = s.Index()
	}
	for {
		s.mu.Lock()
		changed := s.changed
		var e *logpb.Entry
		if last < uint64(len(s.entries)) {
			e = s.entries[last]
		}
		s.mu.Unlock()
		if e != nil {
			if err := stream.Send(&logpb.ListenResponse{Entry: e}); err != nil {
				return err
			}
			last++
			continue
		}
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-s.ctx.Done():
			return status.Error(codes.Unavailable, "log stopped")
		case <-changed:
		}
	}
}
func (s *Server) Iterate(r *logpb.IterateRequest, stream grpc.ServerStreamingServer[logpb.IterateResponse]) error {
	s.mu.Lock()
	end := uint64(len(s.entries))
	start := min(max(r.From, 1)-1, end)
	if r.Limit > 0 {
		end = start + min(end-start, r.Limit)
	}
	entries := s.entries[start:end]
	s.mu.Unlock()
	for _, e := range entries {
		if err := stream.Send(&logpb.IterateResponse{Entry: e}); err != nil {
			return err
		}
	}
	return nil
}
