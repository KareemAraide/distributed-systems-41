// replicatedlogservice.go: the ReplicatedLog service (proto/rlog/v1) of the
// sequencer. Every TryAppend is committed at once, in the order the calls
// take the lock; a ref is committed at most once.
//
// PART III-B — mostly given: TODO 17-18 complete it.

package sequencer

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
)

// ReplicatedLogService is the sequencer's ReplicatedLog service.
type ReplicatedLogService struct {
	rlogv1.UnimplementedReplicatedLogServer

	mu      sync.Mutex
	log     []*rlogv1.Entry   // log[i] has index i+1; never changed once added
	byRef   map[string]uint64 // ref -> index: a ref is committed at most once
	changed chan struct{}     // closed (and replaced) whenever the log grows
}

// NewReplicatedLogService returns an empty log. Register it with
// rlogv1.RegisterReplicatedLogServer, or use NewInProcess in tests.
func NewReplicatedLogService() *ReplicatedLogService {
	return &ReplicatedLogService{byRef: map[string]uint64{}, changed: make(chan struct{})}
}

// TryAppend computes the ref = hash(command, command_id) and commits the
// command at the next index, unless that ref is already committed: then it
// answers AlreadyCommitted with that index. Both answers carry the ref.
func (s *ReplicatedLogService) TryAppend(_ context.Context, req *rlogv1.TryAppendRequest) (*rlogv1.TryAppendResponse, error) {
	if len(req.GetCommandId()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "TryAppend: empty command_id")
	}
	ref := rlog.Ref(req.GetCommand(), req.GetCommandId())
	s.mu.Lock()
	defer s.mu.Unlock()

	// TODO 17 (Part III-B): commit the command at most once (s.mu is held).
	// 1. If ref is in s.byRef, answer AlreadyCommitted with its index.
	// 2. Otherwise append Entry{Index, Command, Ref, CommandId} at the next
	//    index (len(s.log)+1), record the index in s.byRef, wake every
	//    Listen (close s.changed, then make a new one) and answer Accepted.
	// Both answers carry ref (TryAppendResponse.Ref).
	_ = ref
	return nil, status.Error(codes.Unimplemented, "TryAppend: not implemented (Part III-B TODO 17)")

}

// Listen streams the entries after last (only new ones if last is omitted),
// then each new entry, until the caller cancels.
func (s *ReplicatedLogService) Listen(req *rlogv1.ListenRequest, stream grpc.ServerStreamingServer[rlogv1.ListenResponse]) error {

	// TODO 18 (Part III-B): the first index to send. With req.Last set
	// (req.Last != nil), the entry after it; without, the entry after the
	// current end of the log (len(s.log), read under s.mu): only new commits.
	var next uint64
	if next == 0 {
		return status.Error(codes.Unimplemented, "Listen: not implemented (Part III-B TODO 18)")
	}

	for {
		entries, changed := s.from(next, 0)
		for _, e := range entries {
			if err := stream.Send(&rlogv1.ListenResponse{Entry: e}); err != nil {
				return err
			}
			next++
		}
		select {
		case <-changed:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

// Iterate streams the committed entries from req.From (at most req.Limit,
// 0 = all), then ends.
func (s *ReplicatedLogService) Iterate(req *rlogv1.IterateRequest, stream grpc.ServerStreamingServer[rlogv1.IterateResponse]) error {
	entries, _ := s.from(max(req.GetFrom(), 1), req.GetLimit())
	for _, e := range entries {
		if err := stream.Send(&rlogv1.IterateResponse{Entry: e}); err != nil {
			return err
		}
	}
	return nil
}

// Status reports the commit index (= the length of the log).
func (s *ReplicatedLogService) Status(context.Context, *rlogv1.StatusRequest) (*rlogv1.StatusResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &rlogv1.StatusResponse{CommitIndex: uint64(len(s.log))}, nil
}

// from returns the entries from index next on (at most limit, 0 = all) and
// the channel that is closed when the log grows.
func (s *ReplicatedLogService) from(next, limit uint64) ([]*rlogv1.Entry, chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := uint64(len(s.log))
	if next > n {
		return nil, s.changed
	}
	end := n
	if limit > 0 {
		end = min(n, next-1+limit)
	}
	return s.log[next-1 : end], s.changed
}
