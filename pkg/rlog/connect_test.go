// connect_test.go: tests of endpoint parsing and of Connect against a fake
// cluster.

package rlog_test

import (
	"context"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog/impl/sequencer"
)

func TestParseEndpoint(t *testing.T) {
	good := map[string]rlog.Endpoint{
		"local":                {Kind: "local"},
		"member":               {Kind: "member"},
		"leader":               {Kind: "leader"},
		"addr:sequencer:50050": {Kind: "addr", Addrs: []string{"sequencer:50050"}},
		"any:a:1,b:2":          {Kind: "any", Addrs: []string{"a:1", "b:2"}},
		"addr:[::1]:50050":     {Kind: "addr", Addrs: []string{"[::1]:50050"}},
	}
	for s, want := range good {
		got, err := rlog.ParseEndpoint(s)
		if err != nil || got.Kind != want.Kind || len(got.Addrs) != len(want.Addrs) {
			t.Errorf("ParseEndpoint(%q) = %v, %v; want %v", s, got, err, want)
		}
	}
	for _, s := range []string{"", "paxos", "local:x", "addr:", "addr:a:1,b:2", "addr:nohostport", "any:a:1,"} {
		if _, err := rlog.ParseEndpoint(s); err == nil {
			t.Errorf("ParseEndpoint(%q): want an error", s)
		}
	}
}

// fakeCluster is the part of cluster.Cluster that Connect uses.
type fakeCluster struct {
	cluster.Cluster[struct{}, struct{}]
	alg, ep, seqAddr string

	mu      sync.Mutex
	members []cluster.Member
}

func (f *fakeCluster) setMembers(ms []cluster.Member) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.members = ms
}

func (f *fakeCluster) Consensus() (string, string) { return f.alg, f.ep }
func (f *fakeCluster) Sequencer() (string, bool)   { return f.seqAddr, f.seqAddr != "" }
func (f *fakeCluster) Members() []cluster.Member {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.members
}
func (f *fakeCluster) Self() cluster.Member { return f.Members()[0] }

// serveSeq serves a fresh sequencer on a free local port.
func serveSeq(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	rlogv1.RegisterReplicatedLogServer(gs, sequencer.NewReplicatedLogService())
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)
	return lis.Addr().String()
}

// deadAddr is a local address nobody listens on.
func deadAddr(t *testing.T) string {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := lis.Addr().String()
	lis.Close()
	return a
}

func member(i int, addr string, alive bool) cluster.Member {
	h, p, _ := net.SplitHostPort(addr)
	port, _ := strconv.Atoi(p)
	return cluster.Member{Index: cluster.NodeIndx(i), ID: cluster.ServerID("n" + strconv.Itoa(i+1)),
		Addr: cluster.NetAddr{Hostname: h, Port: port}, Alive: alive}
}

// works checks that c reaches a log: one append, then Status says 1.
func works(t *testing.T, c rlogv1.ReplicatedLogClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := []byte("hello")
	if _, err := c.TryAppend(ctx, &rlogv1.TryAppendRequest{Command: cmd, CommandId: []byte("t/1")}, grpc.WaitForReady(true)); err != nil {
		if strings.Contains(err.Error(), "not implemented") {
			t.Skip("Part III-B TODO 17 (sequencer) not done yet: ", err)
		}
		t.Fatal(err)
	}
	if st, err := c.Status(ctx, &rlogv1.StatusRequest{}); err != nil || st.GetCommitIndex() != 1 {
		t.Fatalf("Status = %v, %v; want commit_index 1", st, err)
	}
}

func TestConnect(t *testing.T) {
	addr := serveSeq(t)
	cases := map[string]*fakeCluster{
		"addr":     {alg: "sequencer", ep: "addr:" + addr},
		"any":      {alg: "sequencer", ep: "any:" + deadAddr(t) + "," + addr},
		"member":   {alg: "paxos", ep: "member", members: []cluster.Member{member(0, deadAddr(t), false), member(1, addr, true)}},
		"leader":   {alg: "paxos", ep: "leader", members: []cluster.Member{member(0, deadAddr(t), false), member(1, addr, true), member(2, deadAddr(t), true)}},
		"fallback": {seqAddr: addr},
	}
	for name, cl := range cases {
		t.Run(name, func(t *testing.T) {
			if cl.members == nil {
				cl.members = []cluster.Member{member(0, "127.0.0.1:1", true)}
			}
			c, closer, err := rlog.Connect[struct{}, struct{}](context.Background(), cl)
			if err != nil {
				t.Fatal(err)
			}
			defer closer.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := c.Status(ctx, &rlogv1.StatusRequest{}, grpc.WaitForReady(true)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestConnectLocal(t *testing.T) {
	if _, _, err := rlog.Connect[struct{}, struct{}](context.Background(), &fakeCluster{alg: "paxos", ep: "local"}); err == nil {
		t.Fatal("local before RegisterLocal: want an error")
	}
	rlog.RegisterLocal(sequencer.NewReplicatedLogService())
	defer rlog.RegisterLocal(nil)
	c, closer, err := rlog.Connect[struct{}, struct{}](context.Background(), &fakeCluster{alg: "paxos", ep: "local"})
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()
	works(t, c)
}

// The member target follows the cluster: when the only alive member
// changes, calls reach the new one.
func TestConnectFollowsMembers(t *testing.T) {
	old := rlog.RefreshEvery
	rlog.RefreshEvery = 20 * time.Millisecond
	defer func() { rlog.RefreshEvery = old }()
	cl := &fakeCluster{alg: "paxos", ep: "leader", members: []cluster.Member{member(0, deadAddr(t), true)}}
	c, closer, err := rlog.Connect[struct{}, struct{}](context.Background(), cl)
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	if _, err := c.Status(ctx, &rlogv1.StatusRequest{}); err == nil {
		t.Fatal("dead leader: want an error")
	}
	cancel()
	cl.setMembers([]cluster.Member{member(0, deadAddr(t), false), member(1, serveSeq(t), true)})
	works(t, c)
}
