package consensus

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/KareemAraide/distributed-systems-41/gen/paxos/v1"
	logpb "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Peer resolves the current address of a fixed slot. Tests can wrap the
// transport to drop, delay, duplicate or reorder individual messages.
type Peer func(int) (pb.PaxosClient, error)

type Server struct {
	pb.UnimplementedPaxosServer
	logpb.UnimplementedReplicatedLogServer
	id, n     int
	peer      Peer
	disk      *journal
	restarted bool
	active    atomic.Bool
	omega     *cluster.Omega
	ctx       context.Context
	cancel    context.CancelFunc
	workers   sync.WaitGroup
	mu        sync.Mutex
	decided   map[uint64]*pb.Value // key present with nil means decided no-op
	prefix    uint64
	entries   []*logpb.Entry
	committed map[string]uint64
	changed   chan struct{}
	high      atomic.Uint64
	pending   map[string]bool
	queue     chan *pb.Value
}

func New(ctx context.Context, id, n int, path string, peer Peer, omega *cluster.Omega) (*Server, error) {
	if n < 1 || id < 0 || id >= n {
		return nil, fmt.Errorf("invalid member %d of %d", id, n)
	}
	j, restart, err := openJournal(path)
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(ctx)
	s := &Server{id: id, n: n, disk: j, peer: peer, omega: omega, ctx: life, cancel: cancel, restarted: restart,
		decided: map[uint64]*pb.Value{}, committed: map[string]uint64{}, pending: map[string]bool{}, changed: make(chan struct{}), queue: make(chan *pb.Value, 1024)}
	return s, nil
}
func (s *Server) Close() error {
	s.cancel()
	s.workers.Wait()
	s.disk.mu.Lock()
	defer s.disk.mu.Unlock()
	return s.disk.f.Close()
}
func (s *Server) Prepare(ctx context.Context, b *pb.Ballot) (*pb.Vote, error) {
	if !s.active.Load() {
		return nil, status.Error(codes.Unavailable, "starting")
	}
	v, err := s.disk.vote(b, false, nil)
	return s.response(v, err)
}
func (s *Server) Accept(ctx context.Context, p *pb.Proposal) (*pb.Vote, error) {
	if !s.active.Load() {
		return nil, status.Error(codes.Unavailable, "starting")
	}
	v, err := s.disk.vote(p.GetBallot(), true, p.GetValue())
	return s.response(v, err)
}

// Check the responder slot, since a changed Docker address can be reused.
func (s *Server) response(v *pb.Vote, err error) (*pb.Vote, error) {
	if err != nil {
		return nil, err
	}
	return &pb.Vote{Promised: v.Promised, Accepted: v.Accepted, Value: v.Value, Member: uint32(s.id)}, nil
}

func (s *Server) Decide(ctx context.Context, d *pb.Decision) (*pb.Ack, error) {
	if err := s.learn(d.Slot, d.Value); err != nil {
		return nil, err
	}
	return &pb.Ack{}, nil
}

type responses struct {
	count   int
	highest *pb.Vote
	floor   uint64
}

// Each peer has one sender in each phase. A duplicate network message
// therefore cannot count twice. Late replies go to the old buffered channel.
func (s *Server) phase(ctx context.Context, b *pb.Ballot, own *pb.Vote, call func(context.Context, pb.PaxosClient) (*pb.Vote, error)) responses {
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	replies := make(chan *pb.Vote, s.n)
	replies <- own
	for i := range s.n {
		if i == s.id {
			continue
		}
		go func() {
			var v *pb.Vote
			if c, err := s.peer(i); err == nil {
				v, _ = call(ctx, c)
				if v != nil && int(v.Member) != i {
					v = nil
				}
			}
			replies <- v
		}()
	}
	r := responses{floor: b.Number}
	for left := s.n; left > 0 && r.count <= s.n/2 && r.count+left > s.n/2; left-- {
		select {
		case <-ctx.Done():
			return r
		case v := <-replies:
			if v == nil {
				continue
			}
			r.floor = max(r.floor, v.Promised)
			if v.Promised == b.Number {
				r.count++
				if v.Accepted > r.highest.GetAccepted() {
					r.highest = v
				}
			}
		}
	}
	return r
}

// Propose operates on one instance. Different instances can run concurrently.
// A nil proposal is an ordinary Paxos value that fills a hole in the log.
func (s *Server) Propose(ctx context.Context, slot uint64, original *pb.Value) (*pb.Value, error) {
	var floor uint64
	for ctx.Err() == nil {
		s.mu.Lock()
		known, ok := s.decided[slot]
		s.mu.Unlock()
		if ok {
			return known, nil
		}
		b, own, err := s.disk.begin(slot, floor, s.n, s.id)
		if err != nil {
			return nil, err
		}
		promises := s.phase(ctx, b, own, func(ctx context.Context, c pb.PaxosClient) (*pb.Vote, error) { return c.Prepare(ctx, b) })
		floor = promises.floor
		if promises.count > s.n/2 {
			value := original
			if promises.highest != nil {
				value = promises.highest.Value
			}
			own, err = s.disk.vote(b, true, value)
			if err != nil {
				return nil, err
			}
			p := &pb.Proposal{Ballot: b, Value: value}
			accepted := s.phase(ctx, b, own, func(ctx context.Context, c pb.PaxosClient) (*pb.Vote, error) { return c.Accept(ctx, p) })
			floor = accepted.floor
			if accepted.count > s.n/2 {
				if err = s.learn(slot, value); err != nil {
					return nil, err
				}
				s.broadcast(&pb.Decision{Slot: slot, Value: value})
				return value, nil
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(10+rand.IntN(55)) * time.Millisecond):
		}
	}
	return nil, ctx.Err()
}

func (s *Server) broadcast(d *pb.Decision) {
	for i := range s.n {
		if i == s.id {
			continue
		}
		go func() {
			if c, err := s.peer(i); err == nil {
				ctx, cancel := context.WithTimeout(s.ctx, 400*time.Millisecond)
				defer cancel()
				_, _ = c.Decide(ctx, d) // probes also pull missed decisions
			}
		}()
	}
}

// Decided returns a separate boolean because a gap can be decided as nil.
func (s *Server) Decided(i uint64) (*pb.Value, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	x, ok := s.decided[i]
	return x, ok
}

func (s *Server) learn(i uint64, v *pb.Value) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.decided[i]; ok {
		if !proto.Equal(old, v) {
			return fmt.Errorf("conflicting decisions in instance %d", i)
		}
		return nil
	}
	s.decided[i] = v
	s.noteHigh(i + 1)
	for {
		value, ok := s.decided[s.prefix]
		if !ok {
			break
		}
		s.prefix++
		if value != nil {
			s.deliver(value)
		}
	}
	return nil
}

func (s *Server) noteHigh(n uint64) {
	for old := s.high.Load(); old < n; old = s.high.Load() {
		if s.high.CompareAndSwap(old, n) {
			return
		}
	}
}
