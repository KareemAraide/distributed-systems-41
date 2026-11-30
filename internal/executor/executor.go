// Package executor runs queued game commands on one goroutine.
package executor

import (
	"context"
	"errors"

	gamev1 "github.com/KareemAraide/distributed-systems-41/gen/game/v1"
	"github.com/KareemAraide/distributed-systems-41/internal/sm"
)

// QueueLen bounds the number of waiting commands.
const QueueLen = 1024

// ErrStopped means the executor's Run loop has ended.
var ErrStopped = errors.New("executor stopped")

type request struct {
	cmd   *gamev1.Command
	reply chan *gamev1.Result
}

func newRequest(cmd *gamev1.Command) request {
	// Run must be able to reply even if the caller has stopped waiting.
	return request{cmd: cmd, reply: make(chan *gamev1.Result, 1)}
}

// Only Run accesses state and applied after the executor starts.
type Executor struct {
	queue   chan request
	stopped chan struct{}
	applied int64
	state   *gamev1.State
}

// New creates an executor with an initial command count of zero.
func New(state *gamev1.State) *Executor { return NewAt(state, 0) }

// NewAt continues from the state and command count of an initial snapshot.
func NewAt(state *gamev1.State, applied int64) *Executor {
	return &Executor{
		queue:   make(chan request, QueueLen),
		stopped: make(chan struct{}),
		applied: applied,
		state:   state,
	}
}

// Submit queues one command and waits for its result.
func (e *Executor) Submit(ctx context.Context, cmd *gamev1.Command) (*gamev1.Result, error) {
	r := newRequest(cmd)
	if err := e.enqueue(ctx, r); err != nil {
		return nil, err
	}
	return e.await(ctx, r)
}

func (e *Executor) enqueue(ctx context.Context, r request) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case e.queue <- r:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-e.stopped:
		return ErrStopped
	}
}

func (e *Executor) await(ctx context.Context, r request) (*gamev1.Result, error) {
	// Canceling this wait does not remove an already queued command.
	select {
	case res := <-r.reply:
		return res, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.stopped:
		return nil, ErrStopped
	}
}

// Run owns the state until its process context ends. Call it once.
func (e *Executor) Run(ctx context.Context) {
	defer close(e.stopped)
	for {
		r, ok := e.next(ctx)
		if !ok {
			return
		}
		e.execute(r)
	}
}

func (e *Executor) next(ctx context.Context) (request, bool) {
	if ctx.Err() != nil {
		return request{}, false
	}
	select {
	case r := <-e.queue:
		return r, true
	case <-ctx.Done():
		return request{}, false
	}
}

func (e *Executor) execute(r request) {
	res := sm.Execute(e.state, r.cmd)
	// Reads and rejected commands also occupied a position in the queue.
	e.applied++
	r.reply <- res
}
