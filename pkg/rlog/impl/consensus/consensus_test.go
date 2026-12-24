package consensus

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	game "github.com/KareemAraide/distributed-systems-41/gen/game/v1"
	pb "github.com/KareemAraide/distributed-systems-41/gen/paxos/v1"
	logpb "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/internal/grpcsvc"
	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog/rlogtest"
	"github.com/KareemAraide/distributed-systems-41/pkg/smr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type testGroup struct {
	servers  []*Server
	logs     []logpb.ReplicatedLogClient
	isolated []atomic.Bool
}

func group(t *testing.T, n int, lossy bool) *testGroup {
	t.Helper()
	g := &testGroup{isolated: make([]atomic.Bool, n)}
	ctx, cancel := context.WithCancel(context.Background())
	members := make([]cluster.Member, n)
	clients := make([]pb.PaxosClient, n)
	var serial atomic.Uint64
	for i := range n {
		members[i] = cluster.Member{Index: cluster.NodeIndx(i), Alive: true, Ready: true, ID: cluster.ServerID(fmt.Sprintf("n%d", i))}
		peer := func(j int) (pb.PaxosClient, error) {
			if g.isolated[i].Load() || g.isolated[j].Load() {
				return nil, status.Error(codes.Unavailable, "cut")
			}
			return clients[j], nil
		}
		omega := cluster.NewOmega(n)
		s, err := New(ctx, i, n, filepath.Join(t.TempDir(), "votes"), peer, omega)
		if err != nil {
			t.Fatal(err)
		}
		g.servers = append(g.servers, s)
		lis := bufconn.Listen(1 << 20)
		gs := grpc.NewServer()
		pb.RegisterPaxosServer(gs, s)
		logpb.RegisterReplicatedLogServer(gs, s)
		go gs.Serve(lis)
		opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) })}
		if lossy {
			opts = append(opts, grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				switch method {
				case pb.Paxos_Prepare_FullMethodName, pb.Paxos_Accept_FullMethodName, pb.Paxos_Decide_FullMethodName:
					id := serial.Add(1)
					if id%11 == 0 {
						return status.Error(codes.Unavailable, "lost request")
					}
					if id%4 == 0 {
						time.Sleep(8 * time.Millisecond)
					} // concurrent RPCs can overtake
					if id%7 == 0 {
						_ = invoke(ctx, method, req, proto.Clone(reply.(proto.Message)), cc, opts...)
					}
					err := invoke(ctx, method, req, reply, cc, opts...)
					if id%13 == 0 {
						return status.Error(codes.DeadlineExceeded, "lost reply")
					}
					return err
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			}))
		}
		cc, err := grpc.NewClient("passthrough:///test", opts...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { gs.Stop(); cc.Close(); lis.Close() })
		clients[i] = pb.NewPaxosClient(cc)
		g.logs = append(g.logs, logpb.NewReplicatedLogClient(cc))
	}
	for _, s := range g.servers {
		for i := range n {
			s.omega.Observe(i, 0, false, time.Now())
		}
		s.omega.Select(members, time.Now())
		s.Start(func() []cluster.Member { return members }, nil)
	}
	t.Cleanup(func() {
		cancel()
		for _, s := range g.servers {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	return g
}

func TestConformance(t *testing.T) {
	rlogtest.Run(t, func(t *testing.T, n int) []logpb.ReplicatedLogClient { return group(t, n, false).logs })
}

func TestContendingProposers(t *testing.T) {
	for _, n := range []int{3, 5} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			g := group(t, n, true)
			var wg sync.WaitGroup
			for i := range 12 {
				for j := range 2 {
					wg.Go(func() {
						v := &pb.Value{CommandId: []byte(fmt.Sprintf("%d/%d", j, i))}
						if _, err := g.servers[j].Propose(ctx, uint64(i), v); err != nil {
							t.Error(err)
						}
					})
				}
			}
			wg.Wait()
			for i := range 12 {
				want, _ := g.servers[0].Decided(uint64(i))
				for _, s := range g.servers {
					for {
						v, ok := s.Decided(uint64(i))
						if ok {
							if !proto.Equal(v, want) {
								t.Fatalf("disagreement on %d", i)
							}
							break
						}
						if ctx.Err() != nil {
							t.Fatalf("missing slot %d on %d", i, s.id)
						}
						time.Sleep(5 * time.Millisecond)
					}
				}
			}
		})
	}
}

func TestNoMinorityCommit(t *testing.T) {
	g := group(t, 3, false)
	g.isolated[0].Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := g.servers[0].Propose(ctx, 0, &pb.Value{CommandId: []byte("isolated")}); err == nil || g.servers[0].Index() != 0 {
		t.Fatal("minority committed")
	}
	ctx2, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	for g.servers[1].omega.Leader() != 1 || g.servers[2].omega.Leader() != 1 {
		if ctx2.Err() != nil {
			t.Fatal("no replacement leader")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := g.logs[2].TryAppend(ctx2, &logpb.TryAppendRequest{CommandId: []byte("majority")}); err != nil {
		t.Fatal(err)
	}
	stream, err := g.logs[1].Listen(ctx2, &logpb.ListenRequest{Last: proto.Uint64(0)})
	if err != nil {
		t.Fatal(err)
	}
	v, err := stream.Recv()
	if err != nil || string(v.GetEntry().GetCommandId()) != "majority" {
		t.Fatalf("wrong decision: %v %v", v, err)
	}
	g.isolated[0].Store(false)
	for g.servers[0].Index() < 1 {
		if ctx2.Err() != nil {
			t.Fatal("healed node missed decision")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDurableVoteAndTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	j, _, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	v := &pb.Value{CommandId: []byte("old")}
	if _, err = j.vote(&pb.Ballot{Number: 4}, true, v); err != nil {
		t.Fatal(err)
	}
	if _, err = j.vote(&pb.Ballot{Number: 9}, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err = j.f.Write([]byte{0, 0, 0, 7, 0}); err != nil {
		t.Fatal(err)
	}
	j.f.Close()
	j, restarted, err := openJournal(path)
	if err != nil || !restarted {
		t.Fatalf("restore: %v", err)
	}
	got, err := j.vote(&pb.Ballot{Number: 7}, true, nil)
	if err != nil || got.Promised != 9 || got.Accepted != 4 || !proto.Equal(got.Value, v) {
		t.Fatalf("forgot durable promise: %v, %v", got, err)
	}
	_, _, err = j.begin(0, 0, 3, 0)
	if err != nil {
		t.Fatal(err)
	}
	j.f.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err = openJournal(path); err == nil {
		t.Fatal("accepted corrupt record")
	}
}

func TestPrefixSkipsHolesAndDuplicates(t *testing.T) {
	s := group(t, 1, false).servers[0]
	v := &pb.Value{CommandId: []byte("one")}
	if err := s.learn(2, v); err != nil || s.Index() != 0 {
		t.Fatal("delivered over a gap")
	}
	s.learn(1, nil)
	s.learn(0, v)
	s.learn(3, &pb.Value{CommandId: []byte("two")})
	if s.Index() != 2 {
		t.Fatal("expected two log entries")
	}
}

func TestConformanceWithFaults(t *testing.T) {
	rlogtest.Run(t, func(t *testing.T, n int) []logpb.ReplicatedLogClient { return group(t, n, true).logs })
}

// A majority accepted the previous value but the proposer died before Decide.
// The new proposal must adopt it, including if it was a nil decision.
func TestPreserveAcceptedValue(t *testing.T) {
	for _, v := range []*pb.Value{nil, {CommandId: []byte("original")}} {
		g := group(t, 3, false)
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		for _, s := range g.servers[:2] {
			if _, err := s.Accept(ctx, &pb.Proposal{Ballot: &pb.Ballot{Number: 17}, Value: v}); err != nil {
				cancel()
				t.Fatal(err)
			}
		}
		got, err := g.servers[2].Propose(ctx, 0, &pb.Value{CommandId: []byte("new")})
		cancel()
		if err != nil || !proto.Equal(got, v) {
			t.Fatalf("changed an accepted majority: %v %v", got, err)
		}
	}
}

type localView struct {
	cluster.Cluster[struct{}, struct{}]
	id cluster.ServerID
}

func (v localView) Self() cluster.Member      { return cluster.Member{ID: v.id} }
func (localView) AppConfig() struct{}         { return struct{}{} }
func (localView) ServerConfig() struct{}      { return struct{}{} }
func (localView) Consensus() (string, string) { return "paxos", "local" }

func TestGameOnPaxos(t *testing.T) {
	g := group(t, 3, true)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	defer rlog.RegisterLocal(nil)
	init := func(context.Context, struct{}, struct{}) (smr.AppSemantics[*game.Command, *game.Result, *game.Snapshot], error) {
		return grpcsvc.Semantics{}, nil
	}
	var nodes []*smr.Node[*game.Command, *game.Result, *game.Snapshot, struct{}, struct{}]
	for i, s := range g.servers {
		rlog.RegisterLocal(s)
		n, err := smr.StartOn(ctx, localView{id: cluster.ServerID(fmt.Sprintf("n%d", i))}, init, smr.Options{Resubmit: s.omega.Changes()})
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close(context.Background())
		nodes = append(nodes, n)
	}
	var wg sync.WaitGroup
	for i := range 30 {
		wg.Go(func() {
			cmd := &game.Command{Kind: &game.Command_Create{Create: &game.Create{Name: fmt.Sprint(i)}}}
			r, err := nodes[i%3].Execute(ctx, cmd)
			if err != nil || len(r.GetGames()) != 1 {
				t.Errorf("command %d: %v %v", i, r, err)
			}
		})
	}
	wg.Wait()
	var expected *game.Snapshot
	for _, n := range nodes {
		for n.Applied() < 30 {
			if ctx.Err() != nil {
				t.Fatal("replica behind")
			}
			time.Sleep(5 * time.Millisecond)
		}
		snap, index, err := n.Snapshot()
		if err != nil || index != 30 || snap.GetApplied() != 30 || len(snap.GetState().GetGames()) != 30 {
			t.Fatalf("bad snapshot at %d: %v", index, err)
		}
		if expected != nil && !proto.Equal(expected, snap) {
			t.Fatal("divergent game states")
		}
		expected = snap
	}
}
