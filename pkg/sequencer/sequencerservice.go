// Package sequencer is the Sequencer service (proto/sequencer/v1), the
// ordering service of Part III-A: one process that never fails appends
// every proposal to one log and streams it to every node.
//
// sequencerservice.go: the service. cmd/sequencer serves it beside the
// ReplicatedLog service of pkg/rlog/impl/sequencer; the nodes reach it
// through executor.SequencerLog.
//
// PART III — given.
package sequencer

import (
	"context"
	"sync"

	"google.golang.org/grpc"

	sequencerv1 "github.com/KareemAraide/distributed-systems-41/gen/sequencer/v1"
)

// SequencerService orders the log of Part III-A. It keeps the whole log in
// memory (no compaction: the sequencer never fails and is only a stand-in).
type SequencerService struct {
	sequencerv1.UnimplementedSequencerServer

	mu      sync.Mutex
	log     [][]byte      // log[i] has index i+1
	changed chan struct{} // closed (and replaced) whenever the log grows
}

// NewSequencerService returns an empty log. Register it with
// sequencerv1.RegisterSequencerServer.
func NewSequencerService() *SequencerService {
	return &SequencerService{changed: make(chan struct{})}
}

// Propose appends the op: the order of Propose calls is the order of the log.
func (s *SequencerService) Propose(_ context.Context, req *sequencerv1.ProposeRequest) (*sequencerv1.ProposeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, req.GetOp())
	close(s.changed)
	s.changed = make(chan struct{})
	return &sequencerv1.ProposeResponse{Index: uint64(len(s.log))}, nil
}

// Subscribe streams the log from from_index on, then each new entry, until
// the client goes away.
func (s *SequencerService) Subscribe(req *sequencerv1.SubscribeRequest, stream grpc.ServerStreamingServer[sequencerv1.LogEntry]) error {
	next := max(req.GetFromIndex(), 1)
	for {
		s.mu.Lock()
		entries, changed := s.log[min(next-1, uint64(len(s.log))):], s.changed
		s.mu.Unlock()
		for _, op := range entries {
			if err := stream.Send(&sequencerv1.LogEntry{Index: next, Op: op}); err != nil {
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
