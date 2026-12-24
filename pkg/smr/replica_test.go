package smr

// Tests of the node core (replica.go): several replicas on one in-process
// sequencer, with lost replies, broken streams, lost appends and a fatal
// state machine error.

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog/impl/sequencer"
)

// ---- a toy app: a counter. Cmd = the amount to add, CmdResult = the new
// total, State = the total. Adding -1 is a state machine error (fatal). ----

type int64M struct{}

func (int64M) Marshal(v int64) ([]byte, error)   { return strconv.AppendInt(nil, v, 10), nil }
func (int64M) Unmarshal(b []byte) (int64, error) { return strconv.ParseInt(string(b), 10, 64) }

type counter struct{ total int64 }

func (c *counter) Execute(n int64) (int64, error) {
	if n == -1 {
		return 0, errors.New("cannot add -1")
	}
	c.total += n
	return c.total, nil
}
func (c *counter) TakeSnapshot() (int64, error) { return c.total, nil }
func (c *counter) Close() error                 { return nil }

type counterReplica = replica[int64, int64, int64]

// replicas starts n replicas on one log (the client c is shared, like one
// sequencer reached by every node). wrap may add decorators below Marshaled.
func replicas(t *testing.T, ctx context.Context, n int, c rlogv1.ReplicatedLogClient, wrap func(RLog[[]byte]) RLog[[]byte]) []*counterReplica {
	t.Helper()
	rs := make([]*counterReplica, n)
	for i := range rs {
		raw := Resubmit(ctx, wrap(FromClient(c)), nil)
		rs[i] = newReplica(Marshaled(raw, BinaryMarshaling[int64](int64M{})), StateMachine[int64, int64, int64](&counter{}), fmt.Sprintf("n%d@1", i+1))
		if err := rs[i].start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return rs
}

func same(l RLog[[]byte]) RLog[[]byte] { return l }

// converge waits until every replica executed index, then checks they all
// hold the same total.
func converge(t *testing.T, rs []*counterReplica, index uint64, want int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i, r := range rs {
		if err := r.waitApplied(ctx, index); err != nil {
			t.Fatalf("n%d: applied %d, want %d: %v", i+1, r.Applied(), index, err)
		}
		if s, applied, _ := r.snapshot(); s != want || applied != index {
			t.Fatalf("n%d: total %d at %d, want %d at %d", i+1, s, applied, want, index)
		}
	}
}

func newLog(t *testing.T, opts ...sequencer.Option) rlogv1.ReplicatedLogClient {
	c, stop := sequencer.NewInProcess(opts...)
	t.Cleanup(stop)
	return c
}

func TestExecuteOneNode(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	r := replicas(t, ctx, 1, newLog(t), same)[0]
	for i, want := range []int64{5, 8, 18} {
		got, err := r.Execute(ctx, []int64{5, 3, 10}[i])
		if err != nil || got != want {
			t.Fatalf("Execute #%d = %d, %v; want %d", i+1, got, err, want)
		}
	}
}

// run has every replica add 1, perCaller times from each of callers
// goroutines; it checks that each total was returned exactly once.
func run(t *testing.T, ctx context.Context, rs []*counterReplica, callers, perCaller int) int64 {
	t.Helper()
	var mu sync.Mutex
	seen := map[int64]bool{}
	var wg sync.WaitGroup
	for _, r := range rs {
		for range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range perCaller {
					got, err := r.Execute(ctx, 1)
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					if seen[got] {
						t.Errorf("total %d returned twice", got)
					}
					seen[got] = true
					mu.Unlock()
				}
			}()
		}
	}
	wg.Wait()
	return int64(len(rs) * callers * perCaller)
}

func TestExecuteThreeNodes(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	rs := replicas(t, ctx, 3, newLog(t), same)
	n := run(t, ctx, rs, 4, 25)
	converge(t, rs, uint64(n), n)
}

func TestExecuteLostReplies(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	c := newLog(t, sequencer.DropTryAppendReply(func(n int) bool { return n%3 == 0 }))
	rs := replicas(t, ctx, 3, c, same)
	n := run(t, ctx, rs, 3, 20)
	converge(t, rs, uint64(n), n) // a resent command is committed once
}

func TestExecuteBrokenStreams(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	c := newLog(t, sequencer.BreakListen(func(n int) bool { return n%7 == 0 }))
	rs := replicas(t, ctx, 3, c, same)
	n := run(t, ctx, rs, 2, 20)
	converge(t, rs, uint64(n), n)
}

func TestExecuteLostAppend(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	lost := &lossy{RLog: FromClient(newLog(t))}
	lost.n.Store(1) // the first append is "Accepted" and lost
	signal := make(chan struct{})
	r := newReplica(Marshaled(Resubmit(ctx, RLog[[]byte](lost), signal), BinaryMarshaling[int64](int64M{})),
		StateMachine[int64, int64, int64](&counter{}), "n1@1")
	if err := r.start(ctx); err != nil {
		t.Fatal(err)
	}
	done := make(chan int64, 1)
	go func() {
		v, err := r.Execute(ctx, 7)
		if err != nil {
			t.Error(err)
		}
		done <- v
	}()
	select {
	case v := <-done:
		t.Fatalf("result %d before the resend", v)
	case <-time.After(200 * time.Millisecond):
	}
	signal <- struct{}{} // e.g. leader failure detected: resend the buffer
	select {
	case v := <-done:
		if v != 7 {
			t.Fatalf("total %d, want 7", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no result after the resend")
	}
}

func TestCatchUp(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	c := newLog(t)
	rs := replicas(t, ctx, 2, c, same)
	n := run(t, ctx, rs, 2, 10)
	late := replicas(t, ctx, 1, c, same)[0] // start returns only once caught up
	if s, applied, _ := late.snapshot(); applied != uint64(n) || s != n {
		t.Fatalf("late node: total %d at %d, want %d at %d", s, applied, n, n)
	}
}

func TestStateMachineErrorIsFatal(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	rs := replicas(t, ctx, 2, newLog(t), same)
	if _, err := rs[0].Execute(ctx, -1); !errors.Is(err, ErrStopped) {
		t.Fatalf("Execute(-1) err = %v, want ErrStopped", err)
	}
	for i, r := range rs { // every node fails on the same entry
		select {
		case <-r.stopped:
		case <-time.After(3 * time.Second):
			t.Fatalf("n%d still running", i+1)
		}
		if _, err := r.Execute(ctx, 1); !errors.Is(err, ErrStopped) {
			t.Fatalf("n%d: Execute after the error = %v, want ErrStopped", i+1, err)
		}
	}
}
