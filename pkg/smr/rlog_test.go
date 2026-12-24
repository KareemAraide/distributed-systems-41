// rlog_test.go: tests of the RLog decorators (FromClient, Marshaled,
// Resubmit) on the in-process sequencer.

package smr

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/KareemAraide/distributed-systems-41/pkg/rlog/impl/sequencer"
)

// str is a toy app command type; "bad" does not unmarshal.
type strM struct{}

func (strM) Marshal(s string) ([]byte, error) { return []byte(s), nil }
func (strM) Unmarshal(b []byte) (string, error) {
	if string(b) == "bad" {
		return "", errors.New("bad command")
	}
	return string(b), nil
}

func id(n uint64) CommandID { return CommandID{Client: "n1@1", Nonce: n} }

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func inProcessLog(t *testing.T, opts ...sequencer.Option) RLog[[]byte] {
	c, stop := sequencer.NewInProcess(opts...)
	t.Cleanup(stop)
	return FromClient(c)
}

// next reads one entry, or fails the test.
func next[C any](t *testing.T, entries <-chan Entry[C]) Entry[C] {
	t.Helper()
	select {
	case e, ok := <-entries:
		if !ok {
			t.Fatal("entries closed")
		}
		return e
	case <-time.After(3 * time.Second):
		t.Fatal("no entry")
	}
	panic("unreachable")
}

func TestCommandIDRoundTrip(t *testing.T) {
	in := CommandID{Client: "n/2@17", Nonce: 42}
	out, err := ParseCommandID(in.Bytes())
	if err != nil || out != in {
		t.Fatalf("ParseCommandID(%q) = %v, %v", in.Bytes(), out, err)
	}
}

func TestMarshaledRoundTrip(t *testing.T) {
	if err := sequencer.Implemented(); err != nil && strings.Contains(err.Error(), "not implemented") {
		t.Skip("Part III-B TODO 17-18 (sequencer) not done yet: ", err)
	}
	ctx := ctxT(t)
	l := Marshaled(inProcessLog(t), BinaryMarshaling[string](strM{}))
	a, err := l.TryAppend(ctx, "put x", id(1))
	if err != nil || a.Committed || a.Ref == "" {
		t.Fatalf("TryAppend = %+v, %v", a, err)
	}
	entries, _ := l.Follow(ctx, 0)
	e := next(t, entries)
	if e.Index != 1 || e.Cmd != "put x" || e.ID != id(1) || e.Ref != a.Ref {
		t.Fatalf("entry = %+v", e)
	}
	if c, err := l.CommitIndex(ctx); c != 1 || err != nil {
		t.Fatalf("CommitIndex = %d, %v", c, err)
	}
	// The same id again: not appended twice.
	a2, err := l.TryAppend(ctx, "put x", id(1))
	if err != nil || !a2.Committed || a2.Index != 1 || a2.Ref != a.Ref {
		t.Fatalf("second TryAppend = %+v, %v", a2, err)
	}
}

func TestMarshaledBadEntryIsPermanent(t *testing.T) {
	if err := sequencer.Implemented(); err != nil && strings.Contains(err.Error(), "not implemented") {
		t.Skip("Part III-B TODO 17-18 (sequencer) not done yet: ", err)
	}
	ctx := ctxT(t)
	raw := inProcessLog(t)
	if _, err := raw.TryAppend(ctx, []byte("bad"), id(1)); err != nil {
		t.Fatal(err)
	}
	entries, errs := Marshaled(raw, BinaryMarshaling[string](strM{})).Follow(ctx, 0)
	if _, ok := <-entries; ok {
		t.Fatal("got an entry, want entries closed")
	}
	if err := <-errs; err == nil {
		t.Fatal("no error reported")
	}
}

// lossy takes the first n appends and loses them: it answers ok (Accepted)
// or an error, without passing them on. Accepted is not committed.
type lossy struct {
	RLog[[]byte]
	n   atomic.Int32
	err error // nil = answer Accepted
}

func (l *lossy) TryAppend(ctx context.Context, cmd []byte, id CommandID) (Appended, error) {
	if l.n.Add(-1) >= 0 {
		return Appended{}, l.err
	}
	return l.RLog.TryAppend(ctx, cmd, id)
}

func TestResubmitOnSignal(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	lost := &lossy{RLog: inProcessLog(t)}
	lost.n.Store(1)
	signal := make(chan struct{})
	r := Resubmit(ctx, RLog[[]byte](lost), signal)
	entries, _ := r.Follow(ctx, 0)

	if _, err := r.TryAppend(ctx, []byte("a"), id(1)); err != nil { // "Accepted", then lost
		t.Fatal(err)
	}
	if n := r.(*resubmitLog[[]byte]).buffered(); n != 1 {
		t.Fatalf("buffered = %d, want 1", n)
	}
	signal <- struct{}{} // e.g. leader failure detected
	if e := next(t, entries); string(e.Cmd) != "a" || e.ID != id(1) {
		t.Fatalf("entry = %+v", e)
	}
	waitBuffered(t, r, 0)
}

func TestResubmitAfterFailedAppend(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	lost := &lossy{RLog: inProcessLog(t), err: status.Error(codes.Unavailable, "no leader")}
	lost.n.Store(2) // fails twice: the self-signal resends with backoff
	r := Resubmit(ctx, RLog[[]byte](lost), nil)
	entries, _ := r.Follow(ctx, 0)

	if _, err := r.TryAppend(ctx, []byte("a"), id(1)); status.Code(err) != codes.Unavailable {
		t.Fatalf("TryAppend err = %v, want Unavailable", err)
	}
	if e := next(t, entries); string(e.Cmd) != "a" || e.Index != 1 {
		t.Fatalf("entry = %+v", e)
	}
	waitBuffered(t, r, 0)
	select {
	case e := <-entries:
		t.Fatalf("a second entry %+v: committed twice", e)
	case <-time.After(300 * time.Millisecond):
	}
}

func TestResubmitDroppedReply(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	// The sequencer takes the append but the reply is lost (DEADLINE_EXCEEDED).
	r := Resubmit(ctx, inProcessLog(t, sequencer.DropTryAppendReply(func(n int) bool { return n == 1 })), nil)
	entries, _ := r.Follow(ctx, 0)
	if _, err := r.TryAppend(ctx, []byte("a"), id(1)); err == nil {
		t.Fatal("want an error from the dropped reply")
	}
	if e := next(t, entries); e.Index != 1 {
		t.Fatalf("entry = %+v", e)
	}
	waitBuffered(t, r, 0)
	select { // the resend answered AlreadyCommitted: no second entry
	case e := <-entries:
		t.Fatalf("a second entry %+v", e)
	case <-time.After(300 * time.Millisecond):
	}
}

func TestResubmitDropsCancelled(t *testing.T) {
	requireLibrary(t)
	ctx := ctxT(t)
	lost := &lossy{RLog: inProcessLog(t)}
	lost.n.Store(1)
	r := Resubmit(ctx, RLog[[]byte](lost), nil)
	cctx, cancel := context.WithCancel(ctx)
	if _, err := r.TryAppend(cctx, []byte("a"), id(1)); err != nil {
		t.Fatal(err)
	}
	cancel() // the caller gives up
	waitBuffered(t, r, 0)
}

func waitBuffered[C any](t *testing.T, r RLog[C], want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for r.(*resubmitLog[C]).buffered() != want {
		if time.Now().After(deadline) {
			t.Fatalf("buffered = %d, want %d", r.(*resubmitLog[C]).buffered(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// skipIfTODO skips the test while the template's TODOs (Part III-B, TODO
// 12-16 in replica.go and resubmit.go) are not done.
func skipIfTODO(t *testing.T, err error) {
	t.Helper()
	if err != nil && strings.Contains(err.Error(), "not implemented") {
		t.Skip("Part III-B TODO 12-16 not done yet: ", err)
	}
}

// requireLibrary runs one command on a one-node library and skips the test
// while the TODOs are not done.
func requireLibrary(t *testing.T) {
	t.Helper()
	ctx := ctxT(t)
	r := newReplica(Marshaled(Resubmit(ctx, inProcessLog(t), nil), BinaryMarshaling[int64](int64M{})),
		StateMachine[int64, int64, int64](&counter{}), "probe@1")
	if err := r.start(ctx); err != nil {
		t.Fatal(err)
	}
	_, err := r.Execute(ctx, 1)
	skipIfTODO(t, err)
	if err != nil {
		t.Fatal(err)
	}
}
