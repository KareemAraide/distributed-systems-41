// sequencerlog.go: SequencerLog, a Log on the Sequencer service
// (proto/sequencer/v1) of Part III-A. TODO 8-9. Part III-B replaces it with
// the ReplicatedLog client in pkg/smr (smr.FromClient).

package executor

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	sequencerv1 "github.com/KareemAraide/distributed-systems-41/gen/sequencer/v1"
)

// errNotImplemented is returned by the TODOs of the template.
var errNotImplemented = errors.New("not implemented")

// SequencerLog is a Log whose order is decided by the ordering service.
type SequencerLog struct {
	addr      func() (string, error) // the sequencer's current gRPC address
	committed chan Entry

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn // by address: the address may change
}

// NewSequencerLog returns a log ordered by the sequencer at addr(), asked
// again on every call (in the cluster: from etcd). Call Run once.
func NewSequencerLog(addr func() (string, error)) *SequencerLog {
	return &SequencerLog{addr: addr, committed: make(chan Entry), conns: map[string]*grpc.ClientConn{}}
}

// Propose sends op to the sequencer.
func (l *SequencerLog) Propose(ctx context.Context, op []byte) error {
	c, err := l.client()
	if err != nil {
		return err
	}

	// TODO 8: send op to the ordering service (c.Propose with a
	// ProposeRequest) and return its error. It returns once op is in the log.
	_ = c
	return errNotImplemented

}

// Committed delivers the log, in order.
func (l *SequencerLog) Committed() <-chan Entry { return l.committed }

// Run follows the sequencer's log until ctx ends, reconnecting (from the
// next index it still needs) when the stream breaks.
func (l *SequencerLog) Run(ctx context.Context) {
	next := uint64(1)
	for ctx.Err() == nil {
		if err := l.follow(ctx, &next); err != nil && ctx.Err() == nil {
			log.Printf("sequencer log: %v (retrying)", err)
			select {
			case <-time.After(500 * time.Millisecond):
			case <-ctx.Done():
			}
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		c.Close()
	}
}

// follow streams the log from *next onto Committed until the stream
// breaks; *next advances with every entry delivered.
func (l *SequencerLog) follow(ctx context.Context, next *uint64) error {
	c, err := l.client()
	if err != nil {
		return err
	}

	// TODO 9a: open the stream of the log from index *next (c.Subscribe with
	// a SubscribeRequest); return the error if that fails.
	_ = c
	var stream sequencerv1.Sequencer_SubscribeClient
	if stream == nil {
		return errNotImplemented
	}

	for {
		e, err := stream.Recv()
		if err != nil {
			return err // Run reconnects from *next
		}

		// TODO 9b: deliver e on l.committed as an Entry (Index, Op), then set
		// *next to the index after it, so that a reconnect neither skips nor
		// repeats an entry. Give up when ctx ends (select on ctx.Done()).
		_ = e
		return errNotImplemented

	}
}

// client returns a client of the sequencer at its current address,
// reusing one connection per address.
func (l *SequencerLog) client() (sequencerv1.SequencerClient, error) {
	addr, err := l.addr()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	c, ok := l.conns[addr]
	if !ok {
		if c, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials())); err != nil {
			return nil, err
		}
		l.conns[addr] = c
	}
	return sequencerv1.NewSequencerClient(c), nil
}
