package smr

// Tests of node.go without etcd: a fake cluster and the in-process sequencer.

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
)

// counterApp is the toy counter as an app: its config sets the counter's
// start value for Make.
type appCfg struct{ Start int64 }
type srvCfg struct{ Name string }

type counterApp struct{ start int64 }

func (a counterApp) Tools() AppSemanticsTools[int64, int64, int64] {
	m := BinaryMarshaling[int64](int64M{})
	return AppSemanticsTools[int64, int64, int64]{Marshalings: Marshalings[int64, int64, int64]{State: m, Cmd: m, CmdResult: m}}
}

func (a counterApp) StateMachine() interface {
	Make() (StateMachine[int64, int64, int64], error)
	Restore(state int64) (StateMachine[int64, int64, int64], error)
} {
	return counterFactory{a.start}
}

type counterFactory struct{ start int64 }

func (f counterFactory) Make() (StateMachine[int64, int64, int64], error) {
	return &counter{total: f.start}, nil
}
func (f counterFactory) Restore(s int64) (StateMachine[int64, int64, int64], error) {
	return &counter{total: s}, nil
}

func initCounter(_ context.Context, app appCfg, srv srvCfg) (AppSemantics[int64, int64, int64], error) {
	return counterApp{start: app.Start}, nil
}

// fakeCluster answers what the node asks for; every other method panics.
type fakeCluster struct {
	cluster.Cluster[appCfg, srvCfg]
	id string
}

func (f fakeCluster) Self() cluster.Member { return cluster.Member{ID: cluster.ServerID(f.id)} }
func (f fakeCluster) AppConfig() appCfg    { return appCfg{Start: 100} }
func (f fakeCluster) ServerConfig() srvCfg { return srvCfg{Name: f.id} }

type counterNode = Node[int64, int64, int64, appCfg, srvCfg]

func TestStartOnLog(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	c := newLog(t)
	var nodes []*counterNode
	for i := range 3 {
		n, err := startOnLog(ctx, fakeCluster{id: fmt.Sprintf("n%d", i+1)}, c, initCounter, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { n.Close(context.Background()) })
		nodes = append(nodes, n)
	}
	if got := nodes[1].ServerConfig().Name; got != "n2" {
		t.Fatalf("ServerConfig = %q", got)
	}
	// Make started from the app config (100): every node adds to the same total.
	for i, n := range nodes {
		got, err := n.Execute(ctx, 1)
		if err != nil || got != 100+int64(i)+1 {
			t.Fatalf("n%d: Execute = %d, %v; want %d", i+1, got, err, 100+i+1)
		}
	}
	for i, n := range nodes {
		if err := n.waitApplied(ctx, 3); err != nil {
			t.Fatal(err)
		}
		if s, at, _ := n.Snapshot(); s != 103 || at != 3 {
			t.Fatalf("n%d: Snapshot = %d at %d, want 103 at 3", i+1, s, at)
		}
	}
}

func TestStartOnLogInitialAndClose(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	initial, _ := int64M{}.Marshal(40)
	n, err := startOnLog(ctx, fakeCluster{id: "n1"}, newLog(t), initCounter, Options{Initial: initial})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := n.Execute(ctx, 2); err != nil || got != 42 { // Restore(40), not Make(100)
		t.Fatalf("Execute = %d, %v; want 42", got, err)
	}
	if err := n.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-n.Done():
	default:
		t.Fatal("Done not closed after Close")
	}
	if _, err := n.Execute(ctx, 1); !errors.Is(err, ErrStopped) {
		t.Fatalf("Execute after Close = %v, want ErrStopped", err)
	}
	if n.Err() != nil {
		t.Fatalf("Err after Close = %v, want nil", n.Err())
	}
}

func TestFatalErrorStopsNode(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	n, err := startOnLog(ctx, fakeCluster{id: "n1"}, newLog(t), initCounter, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close(context.Background())
	if _, err := n.Execute(ctx, -1); !errors.Is(err, ErrStopped) {
		t.Fatalf("Execute(-1) = %v, want ErrStopped", err)
	}
	<-n.Done()
	if n.Err() == nil {
		t.Fatal("Err = nil after a state machine error")
	}
}
