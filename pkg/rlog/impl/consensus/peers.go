package consensus

import (
	"context"
	"fmt"
	"sync"
	"time"

	pb "github.com/KareemAraide/distributed-systems-41/gen/paxos/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// DialPeers resolves by stable slot. A healed Docker node can publish a new IP.
func DialPeers(members func() []cluster.Member) (Peer, func()) {
	var mu sync.Mutex
	conns := map[string]*grpc.ClientConn{}
	dial := func(i int) (pb.PaxosClient, error) {
		for _, m := range members() {
			if int(m.Index) != i || m.Addr.Hostname == "" {
				continue
			}
			addr := m.Addr.String()
			mu.Lock()
			defer mu.Unlock()
			if conns == nil {
				break
			}
			cc := conns[addr]
			if cc == nil {
				var err error
				cc, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableServiceConfig())
				if err != nil {
					return nil, err
				}
				conns[addr] = cc
			}
			return pb.NewPaxosClient(cc), nil
		}
		return nil, fmt.Errorf("no address for slot %d", i)
	}
	return dial, func() {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
		conns = nil
	}
}

func (s *Server) Probe(_ context.Context, r *pb.Cursor) (*pb.Progress, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := &pb.Progress{Prefix: s.prefix, Used: max(s.prefix, s.high.Load(), s.disk.high()), Busy: len(s.pending) > 0, Member: uint32(s.id)}
	// Bound each response, including recovery from a long outage.
	size := 0
	for i := r.Next; i < s.prefix && len(p.Missing) < 128; i++ {
		d := &pb.Decision{Slot: i, Value: s.decided[i]}
		size += proto.Size(d) + 8
		if size > 3<<20 && len(p.Missing) > 0 {
			break
		}
		p.Missing = append(p.Missing, d)
	}
	return p, nil
}

type observation struct {
	id int
	p  *pb.Progress
}

// Probe one round in parallel. Healthy peers are processed as they reply.
// Missing decisions are pulled even when the leader has no new commands.
func (s *Server) probe(parent context.Context) (int, uint64, error) {
	ctx, cancel := context.WithTimeout(parent, 300*time.Millisecond)
	defer cancel()
	s.mu.Lock()
	cursor := &pb.Cursor{Next: s.prefix}
	s.mu.Unlock()
	replies := make(chan observation, s.n)
	for i := range s.n {
		if i == s.id {
			continue
		}
		go func() {
			var p *pb.Progress
			if c, err := s.peer(i); err == nil {
				p, _ = c.Probe(ctx, cursor)
			}
			replies <- observation{i, p}
		}()
	}
	high := s.disk.high()
	count := 0
	for range s.n - 1 {
		select {
		case <-ctx.Done():
			return count, high, nil
		case obs := <-replies:
			if obs.p == nil || int(obs.p.Member) != obs.id {
				continue
			}
			count++
			s.omega.Observe(obs.id, obs.p.Prefix, obs.p.Busy, time.Now())
			high = max(high, obs.p.Used)
			s.noteHigh(high)
			for _, d := range obs.p.Missing {
				if err := s.learn(d.Slot, d.Value); err != nil {
					return 0, 0, err
				}
			}
		}
	}
	return count, high, nil
}

func (s *Server) Restarted() bool { return s.restarted }

// Recover withholds readiness until a live quorum has supplied an upper
// bound. Already learned decisions short-circuit Propose. An unknown slot is
// resolved by a real ballot, including when its previous proposer died.
func (s *Server) Recover(ctx context.Context) error {
	for ctx.Err() == nil {
		count, high, err := s.probe(ctx)
		if err != nil {
			return err
		}
		if count >= s.n/2+1 || s.n == 1 {
			for i := uint64(0); i < high; i++ {
				if _, err := s.Propose(ctx, i, nil); err != nil {
					return err
				}
			}
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return ctx.Err()
}

// Start follows the cluster startup barrier. The server has already opened
// its disk and registered the gRPC methods by this point.
func (s *Server) Start(members func() []cluster.Member, events <-chan cluster.Event) {
	s.active.Store(true)
	s.workers.Go(s.run)
	s.workers.Go(func() {
		t := time.NewTicker(160 * time.Millisecond)
		defer t.Stop()
		for s.ctx.Err() == nil {
			if _, _, err := s.probe(s.ctx); err != nil {
				panic(err)
			}
			s.mu.Lock()
			s.omega.Observe(s.id, s.prefix, len(s.pending) > 0, time.Now())
			s.mu.Unlock()
			s.omega.Select(members(), time.Now())
			select {
			case <-s.ctx.Done():
				return
			case _, ok := <-events:
				if !ok {
					events = nil
				}
			case <-t.C:
			}
		}
	})
}
