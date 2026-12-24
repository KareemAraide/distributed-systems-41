// Package rlogtest is the conformance suite of the Replicated log: every
// implementation of proto/rlog/v1 must pass it, the sequencer (pkg/rlog/impl/sequencer)
// and your consensus (pkg/rlog/impl/consensus) alike.
//
//	func TestConformance(t *testing.T) { rlogtest.Run(t, myFactory) }
//
// It checks the four guarantees (same log everywhere, no gaps, stable, at
// most once), the ref (TryAppend returns hash(command, command_id), and the
// entry carries the same ref and command_id), duplicate elimination
// (Accepted / AlreadyCommitted, never a second copy, also for concurrent
// retries of one command_id), Listen with and without last, and Iterate
// against Status.
//
// PART III — given.
package rlogtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
)

// Factory starts a fresh, empty log and returns n clients of it, one per
// node (they may all be the same client, as for the sequencer). It stops
// the log with t.Cleanup.
type Factory func(t *testing.T, n int) []rlogv1.ReplicatedLogClient

// Timeout bounds each test of the suite.
var Timeout = 20 * time.Second

// Run runs the whole suite against logs made by f.
func Run(t *testing.T, f Factory) {
	tests := []struct {
		name string
		fn   func(t *testing.T, ctx context.Context, f Factory)
	}{
		{"AppendThenListen", testAppendThenListen},
		{"ConcurrentAppendsSameLog", testConcurrent},
		{"DuplicateAfterCommit", testDuplicateAfterCommit},
		{"ConcurrentRetriesOneRef", testConcurrentRetries},
		{"SameCommandTwoIDs", testSameCommandTwoIDs},
		{"ListenWithoutLast", testListenWithoutLast},
		{"ListenCatchUp", testListenCatchUp},
		{"IterateAndStatus", testIterate},
		{"Stable", testStable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), Timeout)
			defer cancel()
			tc.fn(t, ctx, f)
		})
	}
}

// --- helpers -------------------------------------------------------------

// command is the suite's i-th command with tag.
func command(tag string, i int) []byte { return []byte(fmt.Sprintf("%s-%d", tag, i)) }

// idOf is the command_id the suite gives command (the library would use
// (origin, seq++)).
func idOf(command []byte) []byte { return append([]byte("id/"), command...) }

// appendCmd appends command until it is taken, retrying with the same ref
// as the library would (B3). It returns the response. Test goroutine only.
func appendCmd(t *testing.T, ctx context.Context, c rlogv1.ReplicatedLogClient, cmd []byte) *rlogv1.TryAppendResponse {
	t.Helper()
	r, err := tryAppend(ctx, c, cmd, idOf(cmd))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// tryAppend is appendCmd for other goroutines: it returns the error.
// It checks that the response carries the ref hash(command, command_id).
func tryAppend(ctx context.Context, c rlogv1.ReplicatedLogClient, cmd, id []byte) (*rlogv1.TryAppendResponse, error) {
	want := rlog.Ref(cmd, id)
	for {
		actx, cancel := context.WithTimeout(ctx, 2*time.Second)
		r, err := c.TryAppend(actx, &rlogv1.TryAppendRequest{Command: cmd, CommandId: id})
		cancel()
		if err == nil {
			if r.GetAccepted() == nil && r.GetAlreadyCommitted() == nil {
				return nil, fmt.Errorf("TryAppend(%s): response with no status", cmd)
			}
			if !proto.Equal(r.GetRef(), want) {
				return nil, fmt.Errorf("TryAppend(%s): ref %x, want hash(command, command_id) = %x", cmd, r.GetRef().GetValue(), want.GetValue())
			}
			return r, nil
		}
		switch status.Code(err) {
		case codes.Unavailable, codes.Aborted, codes.DeadlineExceeded:
			if ctx.Err() != nil {
				return nil, fmt.Errorf("TryAppend(%s): %w", cmd, err)
			}
			time.Sleep(20 * time.Millisecond)
		default:
			return nil, fmt.Errorf("TryAppend(%s): %w", cmd, err)
		}
	}
}

// collect reads entries from Listen(last) until it has want of them.
func collect(t *testing.T, ctx context.Context, c rlogv1.ReplicatedLogClient, last *uint64, want int) []*rlogv1.Entry {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := c.Listen(ctx, &rlogv1.ListenRequest{Last: last})
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	var got []*rlogv1.Entry
	for len(got) < want {
		r, err := s.Recv()
		if err != nil {
			t.Fatalf("Listen after %d of %d entries: %v", len(got), want, err)
		}
		got = append(got, r.GetEntry())
	}
	return got
}

// u64 returns a pointer to v.
func u64(v uint64) *uint64 { return &v }

// checkLog checks no gaps from first, refs = hash of commands, each ref once.
func checkLog(t *testing.T, log []*rlogv1.Entry, first uint64) {
	t.Helper()
	seen := map[string]uint64{}
	for i, e := range log {
		if e.GetIndex() != first+uint64(i) {
			t.Fatalf("entry %d has index %d, want %d (gap or reorder)", i, e.GetIndex(), first+uint64(i))
		}
		if len(e.GetCommandId()) == 0 {
			t.Errorf("index %d: entry without command_id", e.GetIndex())
		}
		if !bytes.Equal(e.GetRef().GetValue(), rlog.Ref(e.GetCommand(), e.GetCommandId()).GetValue()) {
			t.Errorf("index %d: ref is not hash(command, command_id) of %q", e.GetIndex(), e.GetCommand())
		}
		if j, dup := seen[string(e.GetRef().GetValue())]; dup {
			t.Errorf("ref of %q committed twice, at %d and %d", e.GetCommand(), j, e.GetIndex())
		}
		seen[string(e.GetRef().GetValue())] = e.GetIndex()
	}
}

// sameLogs checks that every client saw the same entries.
func sameLogs(t *testing.T, logs [][]*rlogv1.Entry) {
	t.Helper()
	for n := 1; n < len(logs); n++ {
		for i := range logs[0] {
			if !proto.Equal(logs[n][i], logs[0][i]) {
				t.Fatalf("node %d differs from node 0 at index %d: %v vs %v", n, i+1, logs[n][i], logs[0][i])
			}
		}
	}
}

// --- tests ---------------------------------------------------------------

// testAppendThenListen: appends through one client, every client lists them.
func testAppendThenListen(t *testing.T, ctx context.Context, f Factory) {
	const n, k = 3, 20
	cs := f(t, n)
	for i := 0; i < k; i++ {
		// Accepted, or AlreadyCommitted at its own index after a lost reply.
		r := appendCmd(t, ctx, cs[i%n], command("a", i))
		if ac := r.GetAlreadyCommitted(); ac != nil && ac.GetIndex() != uint64(i)+1 {
			t.Fatalf("TryAppend of a-%d: %v, want Accepted (or index %d)", i, r, i+1)
		}
	}
	logs := make([][]*rlogv1.Entry, n)
	for j, c := range cs {
		logs[j] = collect(t, ctx, c, u64(0), k)
		checkLog(t, logs[j], 1)
	}
	sameLogs(t, logs)
	for i, e := range logs[0] {
		if want := command("a", i); string(e.GetCommand()) != string(want) || string(e.GetCommandId()) != string(idOf(want)) {
			t.Fatalf("index %d = %q with command_id %q, want %q with %q", i+1, e.GetCommand(), e.GetCommandId(), want, idOf(want))
		}
	}
}

// testConcurrent: every client appends at once; all agree on one log.
func testConcurrent(t *testing.T, ctx context.Context, f Factory) {
	const n, each = 3, 30
	cs := f(t, n)
	var wg sync.WaitGroup
	for j, c := range cs {
		for i := 0; i < each; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cmd := command(fmt.Sprintf("c%d", j), i)
				if _, err := tryAppend(ctx, c, cmd, idOf(cmd)); err != nil {
					t.Error(err)
				}
			}()
		}
	}
	wg.Wait()
	logs := make([][]*rlogv1.Entry, n)
	for j, c := range cs {
		logs[j] = collect(t, ctx, c, u64(0), n*each)
		checkLog(t, logs[j], 1)
	}
	sameLogs(t, logs)
}

// testDuplicateAfterCommit: a second TryAppend of a committed command is
// AlreadyCommitted at its index.
func testDuplicateAfterCommit(t *testing.T, ctx context.Context, f Factory) {
	cs := f(t, 2)
	appendCmd(t, ctx, cs[0], command("x", 0))
	cmd := command("d", 0)
	appendCmd(t, ctx, cs[0], cmd)
	e := collect(t, ctx, cs[1], u64(0), 2)[1] // committed, seen on another node
	for _, c := range cs {
		// wait until this node knows the commit, then resubmit there
		collect(t, ctx, c, u64(1), 1)
		r := appendCmd(t, ctx, c, cmd)
		if r.GetAlreadyCommitted().GetIndex() != e.GetIndex() {
			t.Fatalf("resubmit after commit: %v, want AlreadyCommitted{index: %d}", r, e.GetIndex())
		}
	}
	appendCmd(t, ctx, cs[0], command("y", 0)) // the next entry follows right after
	log := collect(t, ctx, cs[0], u64(0), 3)
	checkLog(t, log, 1)
	if string(log[2].GetCommand()) != "y-0" {
		t.Fatalf("index 3 = %q, want y-0 (a duplicate was appended)", log[2].GetCommand())
	}
}

// testConcurrentRetries: the same command from every client at once is
// committed once.
func testConcurrentRetries(t *testing.T, ctx context.Context, f Factory) {
	const n, retries = 3, 10
	cs := f(t, n)
	cmd := command("r", 0)
	var wg sync.WaitGroup
	for _, c := range cs {
		for i := 0; i < retries; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := tryAppend(ctx, c, cmd, idOf(cmd)); err != nil {
					t.Error(err)
				}
			}()
		}
	}
	wg.Wait()
	appendCmd(t, ctx, cs[0], command("after", 0))
	log := collect(t, ctx, cs[0], u64(0), 2)
	checkLog(t, log, 1)
	if string(log[0].GetCommand()) != "r-0" || string(log[1].GetCommand()) != "after-0" {
		t.Fatalf("log = %q, %q; want r-0 once, then after-0", log[0].GetCommand(), log[1].GetCommand())
	}
	if st, err := cs[0].Status(ctx, &rlogv1.StatusRequest{}); err != nil || st.GetCommitIndex() != 2 {
		t.Fatalf("Status = %v, %v; want commit_index 2", st, err)
	}
}

// The same command under two command_ids is two submissions: two entries,
// two refs. Resubmitting either id is AlreadyCommitted at its own index.
func testSameCommandTwoIDs(t *testing.T, ctx context.Context, f Factory) {
	cs := f(t, 1)
	cmd := []byte("twice")
	a, err := tryAppend(ctx, cs[0], cmd, []byte("id-a"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := tryAppend(ctx, cs[0], cmd, []byte("id-b"))
	if err != nil {
		t.Fatal(err)
	}
	if proto.Equal(a.GetRef(), b.GetRef()) {
		t.Fatal("two command_ids gave the same ref")
	}
	log := collect(t, ctx, cs[0], u64(0), 2)
	checkLog(t, log, 1)
	for i, id := range []string{"id-a", "id-b"} {
		if string(log[i].GetCommandId()) != id {
			t.Fatalf("index %d has command_id %q, want %q", i+1, log[i].GetCommandId(), id)
		}
		r, err := tryAppend(ctx, cs[0], cmd, []byte(id))
		if err != nil {
			t.Fatal(err)
		}
		if r.GetAlreadyCommitted().GetIndex() != uint64(i+1) {
			t.Fatalf("resubmit %s: %v, want AlreadyCommitted{index: %d}", id, r, i+1)
		}
	}
}

// testListenWithoutLast: Listen with no last starts at the next new entry.
func testListenWithoutLast(t *testing.T, ctx context.Context, f Factory) {
	cs := f(t, 1)
	appendCmd(t, ctx, cs[0], command("old", 0))
	collect(t, ctx, cs[0], u64(0), 1) // committed
	lctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := cs[0].Listen(lctx, &rlogv1.ListenRequest{}) // only new commits
	if err != nil {
		t.Fatal(err)
	}
	// The stream may be set up after this append on some implementations,
	// so keep appending until a new entry arrives; it must not be "old".
	go func() {
		for i := 0; lctx.Err() == nil; i++ {
			cmd := command("new", i)
			_, _ = tryAppend(lctx, cs[0], cmd, idOf(cmd))
			time.Sleep(50 * time.Millisecond)
		}
	}()
	r, err := s.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if e := r.GetEntry(); e.GetIndex() < 2 || string(e.GetCommand()) == "old-0" {
		t.Fatalf("Listen without last delivered %v, want only new commits", e)
	}
}

// testListenCatchUp: a late Listen gets the entries it missed first.
func testListenCatchUp(t *testing.T, ctx context.Context, f Factory) {
	cs := f(t, 2)
	for i := 0; i < 5; i++ {
		appendCmd(t, ctx, cs[0], command("e", i))
	}
	collect(t, ctx, cs[1], u64(0), 5)
	lctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := cs[1].Listen(lctx, &rlogv1.ListenRequest{Last: u64(3)})
	if err != nil {
		t.Fatal(err)
	}
	appendCmd(t, ctx, cs[0], command("e", 5))
	for want := uint64(4); want <= 6; want++ {
		r, err := s.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if r.GetEntry().GetIndex() != want || string(r.GetEntry().GetCommand()) != fmt.Sprintf("e-%d", want-1) {
			t.Fatalf("Listen(last=3) got %v, want index %d = e-%d", r.GetEntry(), want, want-1)
		}
	}
}

// iterate returns the entries Iterate streams from from, at most limit.
func iterate(t *testing.T, ctx context.Context, c rlogv1.ReplicatedLogClient, from, limit uint64) []*rlogv1.Entry {
	t.Helper()
	s, err := c.Iterate(ctx, &rlogv1.IterateRequest{From: from, Limit: limit})
	if err != nil {
		t.Fatalf("Iterate: %v", err)
	}
	var got []*rlogv1.Entry
	for {
		r, err := s.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return got
			}
			t.Fatalf("Iterate: %v", err)
		}
		got = append(got, r.GetEntry())
	}
}

// testIterate: Iterate and Status on an empty and a filled log.
func testIterate(t *testing.T, ctx context.Context, f Factory) {
	cs := f(t, 2)
	if st, err := cs[1].Status(ctx, &rlogv1.StatusRequest{}); err != nil || st.GetCommitIndex() != 0 {
		t.Fatalf("empty log: Status = %v, %v; want commit_index 0", st, err)
	}
	if got := iterate(t, ctx, cs[1], 1, 0); len(got) != 0 {
		t.Fatalf("empty log: Iterate gave %d entries", len(got))
	}
	for i := 0; i < 10; i++ {
		appendCmd(t, ctx, cs[0], command("i", i))
	}
	collect(t, ctx, cs[1], u64(0), 10)
	st, err := cs[1].Status(ctx, &rlogv1.StatusRequest{})
	if err != nil || st.GetCommitIndex() != 10 {
		t.Fatalf("Status = %v, %v; want commit_index 10", st, err)
	}
	all := iterate(t, ctx, cs[1], 1, 0)
	if len(all) != 10 {
		t.Fatalf("Iterate(1, 0) gave %d entries, want 10 (= commit_index)", len(all))
	}
	checkLog(t, all, 1)
	if got := iterate(t, ctx, cs[1], 0, 0); len(got) != 10 {
		t.Fatalf("Iterate(0, 0) gave %d entries, want 10", len(got))
	}
	part := iterate(t, ctx, cs[1], 4, 3)
	if len(part) != 3 || part[0].GetIndex() != 4 || part[2].GetIndex() != 6 {
		t.Fatalf("Iterate(4, 3) = %v, want indices 4..6", part)
	}
	if got := iterate(t, ctx, cs[1], 9, 5); len(got) != 2 {
		t.Fatalf("Iterate(9, 5) gave %d entries, want 2 (never past commit_index)", len(got))
	}
	if got := iterate(t, ctx, cs[1], 11, 0); len(got) != 0 {
		t.Fatalf("Iterate(11, 0) gave %d entries, want 0", len(got))
	}
}

// testStable: committed entries never change.
func testStable(t *testing.T, ctx context.Context, f Factory) {
	cs := f(t, 2)
	for i := 0; i < 5; i++ {
		appendCmd(t, ctx, cs[i%2], command("s", i))
	}
	before := collect(t, ctx, cs[0], u64(0), 5)
	for i := 5; i < 10; i++ {
		appendCmd(t, ctx, cs[i%2], command("s", i))
	}
	after := collect(t, ctx, cs[1], u64(0), 10)
	it := iterate(t, ctx, cs[0], 1, 5)
	for i := range before {
		if !proto.Equal(before[i], after[i]) || !proto.Equal(before[i], it[i]) {
			t.Fatalf("index %d changed: %v, later %v, Iterate %v", i+1, before[i], after[i], it[i])
		}
	}
}
