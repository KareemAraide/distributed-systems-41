// sequencer_test.go: the conformance suite (pkg/rlog/rlogtest) on the
// sequencer, with and without faults, and rlog.Follow against it.

package sequencer_test

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog/impl/sequencer"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog/rlogtest"
)

// The sequencer passes the conformance suite: n nodes share one client.
func TestConformance(t *testing.T) {
	skipUntilDone(t)
	rlogtest.Run(t, func(t *testing.T, n int) []rlogv1.ReplicatedLogClient {
		c, stop := sequencer.NewInProcess()
		t.Cleanup(stop)
		cs := make([]rlogv1.ReplicatedLogClient, n)
		for i := range cs {
			cs[i] = c
		}
		return cs
	})
}

// The suite also passes when replies are lost and streams break: the
// client retries with the same ref, Follow reconnects.
func TestConformanceWithFaults(t *testing.T) {
	skipUntilDone(t)
	rlogtest.Run(t, func(t *testing.T, n int) []rlogv1.ReplicatedLogClient {
		c, stop := sequencer.NewInProcess(sequencer.DropTryAppendReply(func(n int) bool { return n%3 == 0 }))
		t.Cleanup(stop)
		cs := make([]rlogv1.ReplicatedLogClient, n)
		for i := range cs {
			cs[i] = c
		}
		return cs
	})
}

// A dropped reply: the append was taken, so the resubmit is AlreadyCommitted.
func TestDroppedReplyThenResubmit(t *testing.T) {
	skipUntilDone(t)
	c, stop := sequencer.NewInProcess(sequencer.DropTryAppendReply(func(n int) bool { return n == 1 }))
	defer stop()
	ctx := context.Background()
	cmd := []byte("once")
	req := &rlogv1.TryAppendRequest{Command: cmd, CommandId: []byte("n1/1")}
	if _, err := c.TryAppend(ctx, req); err == nil {
		t.Fatal("first TryAppend: want the injected error")
	}
	r, err := c.TryAppend(ctx, req)
	if err != nil || r.GetAlreadyCommitted().GetIndex() != 1 {
		t.Fatalf("resubmit: %v, %v; want AlreadyCommitted{index: 1}", r, err)
	}
	if !proto.Equal(r.GetRef(), rlog.Ref(cmd, req.GetCommandId())) {
		t.Fatalf("resubmit: ref %x, want hash(command, command_id)", r.GetRef().GetValue())
	}
}

// An empty command_id is refused: the log could not tell resubmissions apart.
func TestEmptyCommandID(t *testing.T) {
	skipUntilDone(t)
	c, stop := sequencer.NewInProcess()
	defer stop()
	_, err := c.TryAppend(context.Background(), &rlogv1.TryAppendRequest{Command: []byte("x")})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("TryAppend without command_id: %v, want InvalidArgument", err)
	}
}

// Follow reconnects a broken Listen from last+1: no gap, no repeat.
func TestFollowReconnects(t *testing.T) {
	skipUntilDone(t)
	c, stop := sequencer.NewInProcess(sequencer.BreakListen(func(n int) bool { return n%4 == 0 }))
	defer stop()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const k = 25
	for i := 0; i < k; i++ {
		cmd := []byte{byte(i)}
		if _, err := c.TryAppend(ctx, &rlogv1.TryAppendRequest{Command: cmd, CommandId: cmd}); err != nil {
			t.Fatal(err)
		}
	}
	entries, errs := rlog.Follow(ctx, c, 0)
	for want := uint64(1); want <= k; want++ {
		select {
		case e := <-entries:
			if e.GetIndex() != want || e.GetCommand()[0] != byte(want-1) {
				t.Fatalf("got %v, want index %d", e, want)
			}
		case <-ctx.Done():
			t.Fatalf("timeout at index %d (last error: %v)", want, <-errs)
		}
	}
	select {
	case err := <-errs:
		if err == nil {
			t.Fatal("errs closed early")
		}
	default:
		t.Fatal("no broken stream was reported on errs")
	}
}

// Follow ends on an error that reconnecting cannot cure (Unimplemented).
func TestFollowStopsOnPermanentError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lis := bufconn.Listen(1 << 16)
	gs := grpc.NewServer()
	rlogv1.RegisterReplicatedLogServer(gs, struct {
		rlogv1.UnimplementedReplicatedLogServer
	}{})
	go gs.Serve(lis)
	defer gs.Stop()
	conn, err := grpc.NewClient("passthrough:///x",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	entries, errs := rlog.Follow(ctx, rlogv1.NewReplicatedLogClient(conn), 0)
	if err := <-errs; err == nil {
		t.Fatal("want an error")
	}
	if _, ok := <-entries; ok {
		t.Fatal("entries not closed")
	}
}

// skipUntilDone skips while the sequencer's TODO 17-18 (Part III-B) are not
// done.
func skipUntilDone(t *testing.T) {
	t.Helper()
	if err := sequencer.Implemented(); err != nil && strings.Contains(err.Error(), "not implemented") {
		t.Skip("Part III-B TODO 17-18 (sequencer) not done yet: ", err)
	}
}
