package smr

// replica.go: one node's replica of the app's state machine. Execute sends a
// command through the log and waits for its result; the executor goroutine
// executes every committed entry, on every node, in log order.
//
//	Execute (one goroutine per caller)        executor goroutine (one per node)
//	 1. id = (client, nonce++)                 for e := range log.Follow(...)
//	 2. waiting[id] = ch                          r = sm.Execute(e.Cmd)   (error: fatal)
//	 3. log.TryAppend(cmd, id)                    results[e.ID] = r
//	 4. return <-ch  ◀──────────────────────────  waiting[e.ID] ← r      (proposer only)

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrStopped is returned by Execute once the node has stopped: closed, or
// after a fatal error (errors.Is; the error also names the cause).
var ErrStopped = errors.New("smr: node stopped")

type replica[Cmd, CmdResult, State any] struct {
	log    RLog[Cmd]
	sm     StateMachine[Cmd, CmdResult, State]
	smMu   sync.Mutex // held by the executor goroutine while it executes, and by snapshot
	client string     // "<server id>@<start ns>"
	nonce  atomic.Uint64

	mu      sync.Mutex
	applied uint64                       // index of the last executed entry
	grew    chan struct{}                // closed (and replaced) when applied grows
	results map[CommandID]CmdResult      // every entry's result (resubmits; until compaction)
	waiting map[CommandID]chan CmdResult // my own Execute calls
	stopped chan struct{}                // closed when the executor goroutine ends
	cause   error                        // why it ended (nil = ctx ended)
}

func newReplica[Cmd, CmdResult, State any](lg RLog[Cmd], sm StateMachine[Cmd, CmdResult, State], client string) *replica[Cmd, CmdResult, State] {
	return &replica[Cmd, CmdResult, State]{log: lg, sm: sm, client: client,
		grew: make(chan struct{}), results: map[CommandID]CmdResult{},
		waiting: map[CommandID]chan CmdResult{}, stopped: make(chan struct{})}
}

// start catches up and starts the executor goroutine: it replays the log
// from index 1 (no compaction yet) and returns once every entry committed
// before the call is executed. The goroutine runs until ctx ends.
func (r *replica[Cmd, CmdResult, State]) start(ctx context.Context) error {
	c, err := r.commitIndex(ctx)
	if err != nil {
		return err
	}
	entries, errs := r.log.Follow(ctx, 0)
	go r.executor(ctx, entries, errs)
	return r.waitApplied(ctx, c)
}

// commitIndex asks the log how far it is, retrying while it is unavailable.
func (r *replica[Cmd, CmdResult, State]) commitIndex(ctx context.Context) (uint64, error) {
	for {
		c, err := r.log.CommitIndex(ctx)
		if err == nil || !transient(err) {
			return c, err
		}
		select {
		case <-time.After(backoffMin):
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// Execute runs cmd on every node's state machine, through the log, and
// returns its result. An error comes from the library only (ctx ended, node
// stopped, command not marshalable); app errors are inside CmdResult. If ctx
// ends first, the command may still be executed later.
func (r *replica[Cmd, CmdResult, State]) Execute(ctx context.Context, cmd Cmd) (CmdResult, error) {
	var none CmdResult
	id := CommandID{Client: r.client, Nonce: r.nonce.Add(1)}

	if err := ctx.Err(); err != nil {
		return none, err
	}
	select {
	case <-r.stopped:
		return none, r.stopErr()
	default:
	}
	// A local log can deliver the commit before TryAppend returns.
	reply := make(chan CmdResult, 1)
	r.mu.Lock()
	r.waiting[id] = reply
	r.mu.Unlock()
	defer func() { r.mu.Lock(); delete(r.waiting, id); r.mu.Unlock() }()
	a, err := r.log.TryAppend(ctx, cmd, id)
	if err != nil {
		if ctx.Err() != nil {
			return none, ctx.Err()
		}
		if !transient(err) {
			return none, err
		}
	} else if a.Committed {
		if err := r.waitApplied(ctx, a.Index); err != nil {
			return none, err
		}
		r.mu.Lock()
		res := r.results[id]
		r.mu.Unlock()
		return res, nil
	}
	select {
	case res := <-reply:
		return res, nil
	case <-ctx.Done():
		return none, ctx.Err()
	case <-r.stopped:
		return none, r.stopErr()
	}
}

// executor is the executor goroutine: the only place the state changes.
func (r *replica[Cmd, CmdResult, State]) executor(ctx context.Context, entries <-chan Entry[Cmd], errs <-chan error) {
	var cause error
	defer func() {
		r.mu.Lock()
		r.cause = cause
		r.mu.Unlock()
		close(r.stopped)
	}()
	var lastErr error
	for {
		select {
		case e, ok := <-entries:
			if !ok { // ctx ended, or a permanent log error
				if ctx.Err() == nil {
					if err, ok := <-errs; ok {
						lastErr = err
					}
					cause = fmt.Errorf("log stream ended: %v", lastErr)
				}
				return
			}

			// A snapshot must see the updated state and index together.
			r.smMu.Lock()
			res, err := r.sm.Execute(e.Cmd)
			if err != nil {
				r.smMu.Unlock()
				cause = fmt.Errorf("entry %d: state machine: %w", e.Index, err)
				log.Printf("smr: %v", cause)
				return
			}
			r.mu.Lock()
			r.results[e.ID] = res
			r.applied = e.Index
			if ch := r.waiting[e.ID]; ch != nil {
				ch <- res
			}
			close(r.grew)
			r.grew = make(chan struct{})
			r.mu.Unlock()
			r.smMu.Unlock()

		case err, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			lastErr = err
			log.Printf("smr: log: %v (reconnecting)", err)
		case <-ctx.Done():
			return
		}
	}
}

// waitApplied waits until the entry at index has been executed here.
func (r *replica[Cmd, CmdResult, State]) waitApplied(ctx context.Context, index uint64) error {
	for {
		r.mu.Lock()
		applied, grew := r.applied, r.grew
		r.mu.Unlock()
		if applied >= index {
			return nil
		}
		select {
		case <-grew:
		case <-ctx.Done():
			return ctx.Err()
		case <-r.stopped:
			return r.stopErr()
		}
	}
}

// Applied is the index of the last entry executed on this node.
func (r *replica[Cmd, CmdResult, State]) Applied() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.applied
}

// Snapshot returns a snapshot of the state at the current applied index.
// It waits for the executor goroutine between two entries.
func (r *replica[Cmd, CmdResult, State]) snapshot() (State, uint64, error) {
	r.smMu.Lock() // between two entries
	defer r.smMu.Unlock()
	s, err := r.sm.TakeSnapshot()
	return s, r.Applied(), err
}

func (r *replica[Cmd, CmdResult, State]) stopErr() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cause != nil {
		return fmt.Errorf("%w: %v", ErrStopped, r.cause)
	}
	return ErrStopped
}

// transient reports an error after which sending again is needed and safe:
// not taken (UNAVAILABLE, ABORTED) or unknown (DEADLINE_EXCEEDED).
func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.Aborted, codes.DeadlineExceeded:
		return true
	}
	return false
}
