// logexecutor_test.go — Part III: clusters of LogExecutors whose log is
// ordered by the sequencer (it never fails, a stand-in for consensus). Every
// node proposes through Propose and executes what arrives on Committed();
// all nodes must end in the same state. Each test runs on both logs: the
// Sequencer service (SequencerLog, TODO 8-9) and the ReplicatedLog service
// (ReplicatedLog, Part III-B, TODO 10-11 and 17-18), also with lost replies.
//
//	go test -race -run LogExecutor ./pkg/smr/executor/
package executor

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	sequencerv1 "github.com/KareemAraide/distributed-systems-41/gen/sequencer/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog/impl/sequencer"
	seqsvc "github.com/KareemAraide/distributed-systems-41/pkg/sequencer"
)

// node is one cluster member in a test: its executor and its state machine.
type node struct {
	id   string
	exec *LogExecutor[string, string]
	sm   *tally // read only after the cluster stopped
}

// cluster starts n nodes on a log; stop (idempotent) ends them.
type cluster func(t *testing.T, n int) (nodes []*node, stop func())

// stringMarshaling encodes the tally's commands: a string is its bytes.
type stringMarshaling struct{}

func (stringMarshaling) Marshal(s string) ([]byte, error)   { return []byte(s), nil }
func (stringMarshaling) Unmarshal(b []byte) (string, error) { return string(b), nil }

// runningLog is a Log with its Run loop (SequencerLog, ReplicatedLog).
type runningLog interface {
	Log
	Run(ctx context.Context)
}

// startNodes starts n nodes, node i on the log newLog(i); after (if not nil)
// runs once they all stopped.
func startNodes(t *testing.T, n int, newLog func(i int) runningLog, after func()) ([]*node, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var nodes []*node
	for i := 1; i <= n; i++ {
		lg, sm := newLog(i), &tally{}
		nd := &node{id: fmt.Sprintf("n%d", i), sm: sm}
		nd.exec = NewLogExecutor(nd.id, lg, stringMarshaling{}, sm.Execute)
		wg.Add(2)
		go func() { defer wg.Done(); lg.Run(ctx) }()
		go func() { defer wg.Done(); nd.exec.Run(ctx) }()
		nodes = append(nodes, nd)
	}
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			wg.Wait()
			if after != nil {
				after()
			}
		})
	}
	t.Cleanup(stop)
	return nodes, stop
}

// sequencerCluster: the Sequencer service, over real gRPC on a free port.
func sequencerCluster(t *testing.T, n int) ([]*node, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	sequencerv1.RegisterSequencerServer(gs, seqsvc.NewSequencerService())
	go gs.Serve(lis)
	addr := func() (string, error) { return lis.Addr().String(), nil }
	return startNodes(t, n, func(int) runningLog {
		return NewSequencerLog(addr)
	}, gs.Stop)
}

// rlogCluster: the ReplicatedLog service of an in-process sequencer.
func rlogCluster(t *testing.T, n int) ([]*node, func()) { return rlogClusterWith(t, n) }

// lossyRlogCluster is rlogCluster where every 4th TryAppend reply is lost
// (DEADLINE_EXCEEDED after the append was taken): Propose must retry with
// the same command_id, and no command may run twice.
func lossyRlogCluster(t *testing.T, n int) ([]*node, func()) {
	return rlogClusterWith(t, n, sequencer.DropTryAppendReply(func(n int) bool { return n%4 == 0 }))
}

func rlogClusterWith(t *testing.T, n int, opts ...sequencer.Option) ([]*node, func()) {
	t.Helper()
	if err := sequencer.Implemented(); err != nil {
		t.Skip("Part III-B TODO 17-18 (sequencer) not done yet: ", err)
	}
	c, stopSeq := sequencer.NewInProcess(opts...)
	return startNodes(t, n, func(i int) runningLog {
		return NewReplicatedLog(c, fmt.Sprintf("n%d", i))
	}, stopSeq)
}

// eachLog runs test on every kind of log.
func eachLog(t *testing.T, test func(*testing.T, cluster)) {
	t.Run("sequencer", func(t *testing.T) { test(t, sequencerCluster) })
	t.Run("rlog", func(t *testing.T) { test(t, rlogCluster) })
	t.Run("rlog-lossy", func(t *testing.T) { test(t, lossyRlogCluster) })
}

// skipUntilLogDone skips while the log is a skeleton (TODO 8-9 for the
// Sequencer service, TODO 10-11 for the ReplicatedLog service): a read goes
// through the log too.
func skipUntilLogDone(t *testing.T, ctx context.Context, nd *node) {
	t.Helper()
	if _, err := nd.exec.Submit(ctx, "get"); err != nil && strings.Contains(err.Error(), "not implemented") {
		if strings.Contains(t.Name(), "/rlog") {
			t.Skip("Part III-B TODO 10-11 not done yet: ", err)
		}
		t.Skip("Part III-A TODO 8-9 not done yet: ", err)
	}
}

func TestLogExecutorSameState(t *testing.T) { eachLog(t, testSameState) }

func testSameState(t *testing.T, start cluster) {
	const n, each = 3, 30
	nodes, stop := start(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	skipUntilLogDone(t, ctx, nodes[0])

	// Every node submits at once: increments (order does not matter for the
	// count) and appends (the log's order decides the list).
	var wg sync.WaitGroup
	for _, nd := range nodes {
		for j := range each {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, c := range []string{"inc", fmt.Sprintf("add %s-%d", nd.id, j)} {
					if _, err := nd.exec.Submit(ctx, c); err != nil {
						t.Errorf("%s: %v", nd.id, err)
					}
				}
			}()
		}
	}
	wg.Wait()

	// A read goes through the log too: every node sees every write.
	for _, nd := range nodes {
		res, err := nd.exec.Submit(ctx, "get")
		if err != nil {
			t.Fatal(err)
		}
		if want := fmt.Sprintf("n=%d", n*each); res != want {
			t.Errorf("%s: %s, want %s", nd.id, res, want)
		}
	}

	// Let every node execute the last entry (the last read may still be on
	// its way to the others), stop, then compare: same entries executed,
	// same state everywhere.
	for wait := time.Now().Add(5 * time.Second); time.Now().Before(wait); time.Sleep(10 * time.Millisecond) {
		caughtUp := true
		for _, nd := range nodes[1:] {
			caughtUp = caughtUp && nd.exec.Applied() == nodes[0].exec.Applied()
		}
		if caughtUp {
			break
		}
	}
	stop()
	first := nodes[0]
	for _, nd := range nodes[1:] {
		if nd.exec.Applied() != first.exec.Applied() {
			t.Errorf("%s applied %d entries, %s %d", nd.id, nd.exec.Applied(), first.id, first.exec.Applied())
		}
		if nd.sm.n != first.sm.n || !slices.Equal(nd.sm.list, first.sm.list) {
			t.Errorf("%s ends in another state than %s:\n%v\nvs\n%v", nd.id, first.id, *nd.sm, *first.sm)
		}
	}
}

func TestLogExecutorAnswersOnlyItsOwnCaller(t *testing.T) { eachLog(t, testOwnCaller) }

func testOwnCaller(t *testing.T, start cluster) {
	nodes, _ := start(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	skipUntilLogDone(t, ctx, nodes[0])
	// n2 appends first, then n1: each node gets the result of its own
	// command, not the other's.
	if r, err := nodes[1].exec.Submit(ctx, "add a"); err != nil || r != "a@1" {
		t.Fatalf("n2: %q %v, want a@1", r, err)
	}
	if r, err := nodes[0].exec.Submit(ctx, "add b"); err != nil || r != "b@2" {
		t.Fatalf("n1: %q %v, want b@2", r, err)
	}
}
