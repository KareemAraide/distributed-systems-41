// replicatedlog.go: ReplicatedLog, a Log on the ReplicatedLog service
// (proto/rlog/v1): the sequencer now, your consensus later. Part III-B, TODO 10-11.
// It is the first step of Part III-B; pkg/smr then replaces it: smr.FromClient + smr.Resubmit.

package executor

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
)

// ReplicatedLog is a Log on the ReplicatedLog service. It moves the
// LogExecutor from the Sequencer service (SequencerLog) onto the black-box
// interface of Part III-B, without changing the executor.
type ReplicatedLog struct {
	c         rlogv1.ReplicatedLogClient
	origin    string        // this node in this life: the first half of every command_id
	seq       atomic.Uint64 // the second half: 1, 2, 3, ...
	committed chan Entry
}

// NewReplicatedLog returns a Log on the Replicated log c (from rlog.Connect,
// or sequencer.NewInProcess in tests). origin names this node in this life (e.g.
// its id and start time): command_ids must never repeat, also after a
// restart. Call Run once.
func NewReplicatedLog(c rlogv1.ReplicatedLogClient, origin string) *ReplicatedLog {
	return &ReplicatedLog{c: c, origin: origin, committed: make(chan Entry)}
}

// Propose hands op to the Replicated log under a new command_id (origin,
// seq++). A retry keeps that command_id, so the log never commits op twice.
func (l *ReplicatedLog) Propose(ctx context.Context, op []byte) error {
	id := fmt.Appendf(nil, "%s/%d", l.origin, l.seq.Add(1))
	req := &rlogv1.TryAppendRequest{Command: op, CommandId: id}

	for {
		actx, cancel := context.WithTimeout(ctx, attemptTimeout)
		_, err := l.c.TryAppend(actx, req)
		cancel()
		if !retry(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryWait):
		}
	}
}

const (
	attemptTimeout = time.Second           // one TryAppend; ctx bounds them all
	retryWait      = 50 * time.Millisecond // pause before the next attempt
)

// retry reports a TryAppend error after which proposing again with the same
// command_id is needed and safe: not taken (UNAVAILABLE, ABORTED) or unknown
// (DEADLINE_EXCEEDED: no reply in time; the log drops a duplicate).
func retry(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.Aborted, codes.DeadlineExceeded:
		return true
	}
	return false
}

// Committed delivers the log, in order.
func (l *ReplicatedLog) Committed() <-chan Entry { return l.committed }

// Run follows the log from its first entry until ctx ends (rlog.Follow
// reconnects a broken stream from the next index it still needs).
func (l *ReplicatedLog) Run(ctx context.Context) {
	entries, errs := rlog.Follow(ctx, l.c, 0)
	for {
		select {
		case e, ok := <-entries:
			if !ok {
				return
			}

			select {
			case l.committed <- Entry{Index: e.Index, Op: e.Command}:
			case <-ctx.Done():
				return
			}

		case err, ok := <-errs:
			if !ok {
				errs = nil // closed: entries closes too
				continue
			}
			log.Printf("replicated log: %v (reconnecting)", err)
		}
	}
}
