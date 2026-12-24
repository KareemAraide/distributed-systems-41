// inprocess.go: NewInProcess, the ReplicatedLog service over an in-memory
// connection, with injected faults (tests).

package sequencer

import (
	"context"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
)

// Option configures NewInProcess.
type Option func(*faults)

// DropTryAppendReply makes TryAppend call n (1, 2, ...) lose its reply when
// drop(n) is true: the append is taken, but the caller gets
// DEADLINE_EXCEEDED, as after a timeout. Tests the resubmit path.
func DropTryAppendReply(drop func(n int) bool) Option {
	return func(f *faults) { f.dropReply = drop }
}

// BreakListen breaks a Listen stream with UNAVAILABLE just before it would
// send entry number n (1, 2, ..., counted over all streams) when brk(n) is
// true. Tests reconnecting from last+1 (rlog.Follow).
func BreakListen(brk func(n int) bool) Option {
	return func(f *faults) { f.breakListen = brk }
}

// faults counts the calls and decides which ones fail.
type faults struct {
	dropReply   func(int) bool
	breakListen func(int) bool

	mu              sync.Mutex
	appends, listen int
}

// next counts one more call and reports whether pred makes it fail.
func (f *faults) next(counter *int, pred func(int) bool) bool {
	if pred == nil {
		return false
	}
	f.mu.Lock()
	*counter++
	n := *counter
	f.mu.Unlock()
	return pred(n)
}

// NewInProcess starts a fresh sequencer behind an in-memory gRPC connection
// (bufconn) and returns a client of it and a function that stops both.
// Every call to the returned client reaches the same log, so one client can
// be shared by many simulated nodes.
func NewInProcess(opts ...Option) (rlogv1.ReplicatedLogClient, func()) {
	f := &faults{}
	for _, o := range opts {
		o(f)
	}
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			resp, err := h(ctx, req)
			if err == nil && info.FullMethod == rlogv1.ReplicatedLog_TryAppend_FullMethodName && f.next(&f.appends, f.dropReply) {
				return nil, status.Error(codes.DeadlineExceeded, "seq: TryAppend reply dropped (fault injection)")
			}
			return resp, err
		}),
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			if info.FullMethod == rlogv1.ReplicatedLog_Listen_FullMethodName && f.breakListen != nil {
				ss = &breakingStream{ServerStream: ss, f: f}
			}
			return h(srv, ss)
		}),
	)
	rlogv1.RegisterReplicatedLogServer(gs, NewReplicatedLogService())
	go gs.Serve(lis)
	conn, err := grpc.NewClient("passthrough:///seq",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err) // only for a malformed target, which this is not
	}
	var once sync.Once
	return rlogv1.NewReplicatedLogClient(conn), func() {
		once.Do(func() { conn.Close(); gs.Stop() })
	}
}

// breakingStream fails SendMsg when the BreakListen predicate says so.
type breakingStream struct {
	grpc.ServerStream
	f *faults
}

func (s *breakingStream) SendMsg(m any) error {
	if s.f.next(&s.f.listen, s.f.breakListen) {
		return status.Error(codes.Unavailable, "seq: Listen stream broken (fault injection)")
	}
	return s.ServerStream.SendMsg(m)
}

// Implemented returns nil once the sequencer's TODO 17-18 (Part III-B) are
// done, else their "not implemented" error: one append on a fresh in-process
// sequencer, then Listen from the start. Tests that need a working sequencer
// skip while it returns an error.
func Implemented() error {
	c, stop := NewInProcess()
	defer stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.TryAppend(ctx, &rlogv1.TryAppendRequest{Command: []byte("probe"), CommandId: []byte("probe")}); err != nil {
		return err
	}
	var last uint64
	s, err := c.Listen(ctx, &rlogv1.ListenRequest{Last: &last})
	if err == nil {
		_, err = s.Recv()
	}
	return err
}
