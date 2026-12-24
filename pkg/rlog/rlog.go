// Package rlog is the client side of the Replicated log (proto/rlog/v1): the
// black-box multi-consensus that the SMR library (pkg/smr) builds on.
//
//	Ref(command, id)      the CommandRef: hash(command, command_id), SHA-256
//	Follow(ctx, c, last)  committed entries from last+1, reconnecting Listen
//	Connect(ctx, cl)      the ReplicatedLog that etcd selects (connect.go)
//
// Implementations: pkg/rlog/impl/sequencer (the sequencer, given) and pkg/rlog/impl/consensus
// (yours). Both must pass the conformance suite in pkg/rlog/rlogtest.
//
// PART III — given.
package rlog

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
)

// Ref returns the CommandRef of a submitted command: hash(command,
// command_id), the SHA-256 of len(commandID) ‖ commandID ‖ command (the
// length as an unsigned varint, so that two different pairs never hash the
// same bytes). The log computes it in TryAppend: a resubmission with the same
// command_id keeps its ref, two submissions with different ids never share one.
func Ref(command, commandID []byte) *rlogv1.CommandRef {
	h := sha256.New()
	h.Write(binary.AppendUvarint(nil, uint64(len(commandID))))
	h.Write(commandID)
	h.Write(command)
	return &rlogv1.CommandRef{Value: h.Sum(nil)}
}

// Follow streams the committed entries after index last (0 = from the
// start), in order and without gaps, until ctx ends. A broken Listen stream
// is reopened from the next index it still needs, so no entry is skipped or
// repeated. Errors that a reconnect may cure are sent on errs (the latest
// one; never blocks); an error that it cannot cure (e.g. Unimplemented) is
// sent and ends the stream. Both channels are closed at the end.
func Follow(ctx context.Context, c rlogv1.ReplicatedLogClient, last uint64) (<-chan *rlogv1.Entry, <-chan error) {
	entries, errs := make(chan *rlogv1.Entry), make(chan error, 1)
	go func() {
		defer close(entries)
		defer close(errs)
		const firstWait = 50 * time.Millisecond
		next, backoff := last+1, firstWait
		for ctx.Err() == nil {
			before := next
			err := follow(ctx, c, &next, entries)
			if ctx.Err() != nil {
				return
			}
			report(errs, err)
			if permanent(err) {
				return
			}
			if next > before { // the stream worked for a while: reconnect fast
				backoff = firstWait
			}
			select {
			case <-time.After(backoff):
				backoff = min(2*backoff, 2*time.Second)
			case <-ctx.Done():
				return
			}
		}
	}()
	return entries, errs
}

// follow runs one Listen stream; *next is the index it needs next.
func follow(ctx context.Context, c rlogv1.ReplicatedLogClient, next *uint64, out chan<- *rlogv1.Entry) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	last := *next - 1
	stream, err := c.Listen(ctx, &rlogv1.ListenRequest{Last: &last})
	if err != nil {
		return err
	}
	for {
		r, err := stream.Recv()
		if err != nil {
			return err
		}
		e := r.GetEntry()
		if e.GetIndex() != *next {
			return fmt.Errorf("rlog: Listen sent index %d, want %d", e.GetIndex(), *next)
		}
		select {
		case out <- e:
			*next++
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// report replaces any unread error on errs by err (errs has room for one).
func report(errs chan error, err error) {
	if err == nil {
		return
	}
	select {
	case <-errs:
	default:
	}
	errs <- err
}

// permanent reports errors that reconnecting does not cure.
func permanent(err error) bool {
	switch status.Code(err) {
	case codes.Unimplemented, codes.InvalidArgument, codes.PermissionDenied, codes.Unauthenticated:
		return true
	}
	return false
}
