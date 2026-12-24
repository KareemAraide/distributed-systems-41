// resubmit.go: Resubmit, the RLog decorator that keeps each command until it
// is seen committed and sends it again when needed.

package smr

import (
	"context"
	"maps"
	"sync"
	"time"
)

// Resubmit keeps every command until it is seen committed, and resends the
// whole buffer on a signal. A plain retry is not enough: Accepted is not
// committed. A leader can take a command and fail before it commits it, and
// then TryAppend has already returned OK.
//
// Signals: Resubmit signals itself when a TryAppend fails (and resends after
// a backoff). Other signals depend on the consensus and cluster design and
// are injected through signal (e.g. "leader failure detected"); nil = none.
// Resending is safe: the same command_id gives the same ref, and the log
// never commits a ref twice.
//
// The buffer is cleared by Follow, so the caller must keep Follow running.
// A command whose TryAppend ctx ends is dropped from the buffer: it may still
// commit if it was taken, and is then executed as usual.
func Resubmit[C any](ctx context.Context, inner RLog[C], signal <-chan struct{}) RLog[C] {
	r := &resubmitLog[C]{inner: inner, signal: signal, wake: make(chan struct{}, 1),
		pending: map[CommandID]*pending[C]{}}
	go r.resubmitter(ctx)
	return r
}

// Timing of Resubmit's attempts.
var (
	attemptTimeout = time.Second           // one TryAppend; the caller's ctx bounds them all
	backoffMin     = 50 * time.Millisecond // first wait after a failed TryAppend
	backoffMax     = 2 * time.Second       // the wait doubles up to this
)

type resubmitLog[C any] struct {
	inner  RLog[C]
	signal <-chan struct{} // injected
	wake   chan struct{}   // self-signal: a TryAppend failed

	mu      sync.Mutex
	pending map[CommandID]*pending[C] // sent, not yet seen committed
}

type pending[C any] struct {
	cmd  C
	ctx  context.Context // the caller's
	stop func() bool     // stops the AfterFunc that drops it when ctx ends
}

func (r *resubmitLog[C]) TryAppend(ctx context.Context, cmd C, id CommandID) (Appended, error) {

	r.mu.Lock()
	p := &pending[C]{cmd: cmd, ctx: ctx}
	r.pending[id] = p
	p.stop = context.AfterFunc(ctx, func() { r.done(id) })
	r.mu.Unlock()
	return r.attempt(ctx, cmd, id)
}

// attempt sends cmd once. On success the buffer keeps it until Follow sees
// it (unless it is already committed); on failure the next round resends it.
func (r *resubmitLog[C]) attempt(ctx context.Context, cmd C, id CommandID) (Appended, error) {
	actx, cancel := context.WithTimeout(ctx, attemptTimeout)
	a, err := r.inner.TryAppend(actx, cmd, id)
	cancel()
	switch {
	case err != nil && !transient(err):
		r.done(id)
	case err != nil:
		r.kick()
	case a.Committed:
		r.done(id)
	}
	return a, err
}

func (r *resubmitLog[C]) Follow(ctx context.Context, last uint64) (<-chan Entry[C], <-chan error) {
	in, errs := r.inner.Follow(ctx, last)
	return mapEntries(ctx, in, errs, func(e Entry[C]) (Entry[C], error) {

		r.done(e.ID)
		return e, nil
	})
}

func (r *resubmitLog[C]) CommitIndex(ctx context.Context) (uint64, error) {
	return r.inner.CommitIndex(ctx)
}

// resubmitter is the background goroutine: on every signal it resends the
// entire buffer.
func (r *resubmitLog[C]) resubmitter(ctx context.Context) {
	// A remote leader may step down briefly between two local observations.
	// Retry outstanding references periodically as well as on leader changes.
	retry := time.NewTicker(time.Second)
	defer retry.Stop()
	backoff := backoffMin
	for {
		select {
		case <-ctx.Done():
			return
		case <-retry.C:
		case <-r.signal: // injected: resend at once
		case <-r.wake: // a TryAppend failed: resend after a backoff
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
		}
		if r.resendAll() {
			backoff = backoffMin
		} else {
			backoff = min(2*backoff, backoffMax)
		}
	}
}

// resendAll sends every buffered command again, with its own id and its
// caller's ctx. It reports whether every attempt succeeded.
func (r *resubmitLog[C]) resendAll() bool {

	r.mu.Lock()
	batch := maps.Clone(r.pending)
	r.mu.Unlock()
	ok := true
	for id, p := range batch {
		if p.ctx.Err() != nil {
			continue
		}
		if _, err := r.attempt(p.ctx, p.cmd, id); err != nil {
			ok = false
		}
	}
	return ok
}

// kick signals the resubmitter without blocking.
func (r *resubmitLog[C]) kick() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// done drops id from the buffer.
func (r *resubmitLog[C]) done(id CommandID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.pending[id]; ok {
		p.stop()
		delete(r.pending, id)
	}
}

// buffered is the number of commands in the buffer (tests).
func (r *resubmitLog[C]) buffered() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending)
}
