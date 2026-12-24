// logexecutor.go: LogExecutor, the Part II executor rewired to a replicated
// log. The queue of Part II becomes the log's two channels:
//
//	Submit:  command -> Proposal{node, request id, command} -> log.Propose
//	Run:     log.Committed() -> execute, on every node, in log order;
//	         the node that proposed a command hands the result to its caller
//
// Every node executes every command, so every node ends in the same state.
//
// Part III-A stepping stone: in Part III-B this is refactored into the SMR
// library: Run becomes the executor goroutine of pkg/smr/replica.go, and
// the Proposal{node, request id} envelope becomes the log's command_id.
//
// PART III — given.

package executor

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	executorv1 "github.com/KareemAraide/distributed-systems-41/gen/executor/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/smr"
)

// LogExecutor executes the commands of a replicated log on one node.
type LogExecutor[C, R any] struct {
	node    string
	log     Log
	cmds    smr.BinaryMarshaling[C] // a command <-> the bytes in a Proposal
	execute Execute[C, R]           // called by Run only

	mu      sync.Mutex
	nextID  uint64
	waiting map[uint64]chan R // request id -> its Submit
	applied uint64            // index of the last executed entry
	stopped chan struct{}
}

// NewLogExecutor returns the executor of node on log: cmds encodes the
// commands, execute runs one. Call Run once.
func NewLogExecutor[C, R any](node string, log Log, cmds smr.BinaryMarshaling[C], execute Execute[C, R]) *LogExecutor[C, R] {
	return &LogExecutor[C, R]{node: node, log: log, cmds: cmds, execute: execute,
		// A restarted node reads the log again from the start, with the
		// proposals of its earlier life: its request ids must not repeat them.
		nextID:  uint64(time.Now().UnixNano()),
		waiting: map[uint64]chan R{}, stopped: make(chan struct{})}
}

// Submit proposes cmd and waits until this node executed it.
//
// If ctx ends first, Submit returns ctx.Err(), but the command may still be
// executed (everywhere): a client that timed out cannot tell.
func (x *LogExecutor[C, R]) Submit(ctx context.Context, cmd C) (R, error) {
	var none R
	b, err := x.cmds.Marshal(cmd)
	if err != nil {
		return none, err
	}
	x.mu.Lock()
	x.nextID++
	id, reply := x.nextID, make(chan R, 1)
	x.waiting[id] = reply
	x.mu.Unlock()
	defer func() { x.mu.Lock(); delete(x.waiting, id); x.mu.Unlock() }()

	op, err := proto.Marshal(&executorv1.Proposal{NodeId: x.node, RequestId: id, Command: b})
	if err != nil {
		return none, err
	}
	if err := x.log.Propose(ctx, op); err != nil {
		return none, err
	}
	select {
	case res := <-reply:
		return res, nil
	case <-ctx.Done():
		return none, ctx.Err()
	case <-x.stopped:
		return none, ErrStopped
	}
}

// Run executes the committed entries in log order until ctx ends. Call it
// once, in its own goroutine.
func (x *LogExecutor[C, R]) Run(ctx context.Context) {
	defer close(x.stopped)
	for {
		select {
		case e := <-x.log.Committed():
			p, cmd := x.decode(e)
			res := x.execute(cmd)
			x.mu.Lock()
			x.applied = e.Index
			if p.GetNodeId() == x.node {
				if reply, ok := x.waiting[p.GetRequestId()]; ok {
					reply <- res // buffered: never blocks
				}
			}
			x.mu.Unlock()
		case <-ctx.Done():
			return
		}
	}
}

// decode unpacks a log entry into its Proposal and command. A bad entry is
// fatal: every node would fail on it the same way.
func (x *LogExecutor[C, R]) decode(e Entry) (*executorv1.Proposal, C) {
	p := &executorv1.Proposal{}
	if err := proto.Unmarshal(e.Op, p); err != nil {
		panic(fmt.Sprintf("log entry %d: %v", e.Index, err))
	}
	cmd, err := x.cmds.Unmarshal(p.GetCommand())
	if err != nil {
		panic(fmt.Sprintf("log entry %d: command: %v", e.Index, err))
	}
	return p, cmd
}

// Applied is the index of the last entry this node executed.
func (x *LogExecutor[C, R]) Applied() uint64 {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.applied
}
