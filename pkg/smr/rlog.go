package smr

// The Replicated log as the library sees it: one interface, RLog, and
// decorators that each implement it by wrapping another one. Start composes
//
//	Marshaled(Resubmit(ctx, FromClient(client), signal), tools.Marshalings.Cmd)
//
//	Execute / executor goroutine
//	       │ RLog[Cmd]
//	   Marshaled   marshal on TryAppend, unmarshal on Follow (a bad entry is permanent)
//	       │ RLog[[]byte]
//	   Resubmit    buffer until seen committed; on a signal resend the whole buffer
//	       │ RLog[[]byte]
//	   FromClient  the rlogv1 gRPC client (sequencer or consensus)

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strconv"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
)

// Details of the RLog contract: TryAppend returns once the command is taken
// (Accepted) or found already committed, and the same id with the same command
// is never committed twice. Follow's errs holds the latest transient error; a
// permanent one is sent there and closes both channels. A node's CommandID
// client is "<server id>@<start ns>", so ids never repeat, even after a restart.

// Shown in the assignment PDF: §14.2, p. 29

// RLog is the Replicated log for commands of type C.
type RLog[C any] interface {
	// TryAppend submits cmd under id; it does not wait for the commit.
	TryAppend(ctx context.Context, cmd C, id CommandID) (Appended, error)
	// Follow delivers the committed entries after last, in order, without gaps.
	Follow(ctx context.Context, last uint64) (entries <-chan Entry[C], errs <-chan error)
	// CommitIndex is the index of the last committed entry.
	CommitIndex(ctx context.Context) (uint64, error)
}

// CommandID names a submitted command; a client never reuses a nonce.
type CommandID struct {
	Client string
	Nonce  uint64
}

// Entry is one committed entry.
type Entry[C any] struct {
	Index uint64
	Cmd   C
	ID    CommandID
	Ref   Ref // the log's name for it: hash(command, command_id)
}

// Ref is the log's name for a command: hash(command, command_id).
type Ref string

// Appended is TryAppend's outcome: Committed = it was already committed, at Index.
type Appended struct {
	Ref       Ref
	Committed bool
	Index     uint64
}

// Bytes encodes id as "<client>/<nonce>".
func (id CommandID) Bytes() []byte { return fmt.Appendf(nil, "%s/%d", id.Client, id.Nonce) }

func (id CommandID) String() string { return string(id.Bytes()) }

// ParseCommandID decodes "<client>/<nonce>".
func ParseCommandID(b []byte) (CommandID, error) {
	i := bytes.LastIndexByte(b, '/')
	if i < 0 {
		return CommandID{}, fmt.Errorf("command_id %q: no '/'", b)
	}
	n, err := strconv.ParseUint(string(b[i+1:]), 10, 64)
	if err != nil {
		return CommandID{}, fmt.Errorf("command_id %q: %v", b, err)
	}
	return CommandID{Client: string(b[:i]), Nonce: n}, nil
}

// ---- FromClient: the base, the gRPC client as an RLog[[]byte] ----

type clientLog struct{ c rlogv1.ReplicatedLogClient }

// FromClient returns the Replicated log behind c (rlog.Connect, or
// sequencer.NewInProcess in tests) as an RLog of raw commands.
func FromClient(c rlogv1.ReplicatedLogClient) RLog[[]byte] { return clientLog{c} }

func (l clientLog) TryAppend(ctx context.Context, cmd []byte, id CommandID) (Appended, error) {
	resp, err := l.c.TryAppend(ctx, &rlogv1.TryAppendRequest{Command: cmd, CommandId: id.Bytes()})
	if err != nil {
		return Appended{}, err // the gRPC code is kept: Resubmit looks at it
	}
	a := Appended{Ref: Ref(resp.GetRef().GetValue())}
	if ac := resp.GetAlreadyCommitted(); ac != nil {
		a.Committed, a.Index = true, ac.GetIndex()
	}
	return a, nil
}

func (l clientLog) Follow(ctx context.Context, last uint64) (<-chan Entry[[]byte], <-chan error) {
	in, errs := rlog.Follow(ctx, l.c, last) // reconnects a broken stream, checks for gaps
	return mapEntries(ctx, in, errs, func(e *rlogv1.Entry) (Entry[[]byte], error) {
		id, _ := ParseCommandID(e.GetCommandId()) // another writer's format: a zero id, never ours
		return Entry[[]byte]{Index: e.GetIndex(), Cmd: e.GetCommand(), ID: id, Ref: Ref(e.GetRef().GetValue())}, nil
	})
}

func (l clientLog) CommitIndex(ctx context.Context) (uint64, error) {
	s, err := l.c.Status(ctx, &rlogv1.StatusRequest{})
	return s.GetCommitIndex(), err
}

// ---- Marshaled: changes the command type, []byte ↔ C ----

type marshaledLog[C any] struct {
	inner RLog[[]byte]
	m     BinaryMarshaling[C]
}

// Marshaled returns inner as an RLog of app commands. It sits above Resubmit,
// so a command is marshaled once, however often it is resent.
func Marshaled[C any](inner RLog[[]byte], m BinaryMarshaling[C]) RLog[C] {
	return marshaledLog[C]{inner, m}
}

func (l marshaledLog[C]) TryAppend(ctx context.Context, cmd C, id CommandID) (Appended, error) {
	b, err := l.m.Marshal(cmd)
	if err != nil {
		return Appended{}, fmt.Errorf("marshal command: %w", err) // the caller's bug: not resent
	}
	return l.inner.TryAppend(ctx, b, id)
}

func (l marshaledLog[C]) Follow(ctx context.Context, last uint64) (<-chan Entry[C], <-chan error) {
	in, errs := l.inner.Follow(ctx, last)
	return mapEntries(ctx, in, errs, func(e Entry[[]byte]) (Entry[C], error) {
		c, err := l.m.Unmarshal(e.Cmd)
		if err != nil { // every node fails on it alike: permanent
			return Entry[C]{}, fmt.Errorf("entry %d: unmarshal command: %w", e.Index, err)
		}
		return Entry[C]{Index: e.Index, Cmd: c, ID: e.ID, Ref: e.Ref}, nil
	})
}

func (l marshaledLog[C]) CommitIndex(ctx context.Context) (uint64, error) {
	return l.inner.CommitIndex(ctx)
}

// ---- Logged: same type, traces every append and entry ----

type loggedLog[C any] struct {
	RLog[C] // CommitIndex passes through
	l       *slog.Logger
}

// Logged returns inner, logging appends and entries at debug level.
func Logged[C any](inner RLog[C], l *slog.Logger) RLog[C] { return loggedLog[C]{inner, l} }

func (g loggedLog[C]) TryAppend(ctx context.Context, cmd C, id CommandID) (Appended, error) {
	a, err := g.RLog.TryAppend(ctx, cmd, id)
	g.l.Debug("rlog append", "id", id, "committed", a.Committed, "index", a.Index, "err", err)
	return a, err
}

func (g loggedLog[C]) Follow(ctx context.Context, last uint64) (<-chan Entry[C], <-chan error) {
	in, errs := g.RLog.Follow(ctx, last)
	return mapEntries(ctx, in, errs, func(e Entry[C]) (Entry[C], error) {
		g.l.Debug("rlog entry", "index", e.Index, "id", e.ID)
		return e, nil
	})
}

// ---- helper ----

// mapEntries passes each entry of in through f, and the errors of errs
// through, until in closes or ctx ends. An error from f is permanent: it is
// reported and both returned channels close.
func mapEntries[A, B any](ctx context.Context, in <-chan A, errs <-chan error, f func(A) (B, error)) (<-chan B, <-chan error) {
	out, outErrs := make(chan B), make(chan error, 1)
	go func() {
		defer close(out)
		defer close(outErrs)
		for {
			select {
			case a, ok := <-in:
				if !ok {
					if errs != nil { // the inner permanent error, if any, came just before
						if err, ok := <-errs; ok {
							report(outErrs, err)
						}
					}
					return
				}
				b, err := f(a)
				if err != nil {
					report(outErrs, err)
					return
				}
				select {
				case out <- b:
				case <-ctx.Done():
					return
				}
			case err, ok := <-errs:
				if !ok {
					errs = nil
					continue
				}
				report(outErrs, err)
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, outErrs
}

// report keeps only the latest error in errs (capacity 1); it never blocks.
func report(errs chan error, err error) {
	select {
	case <-errs:
	default:
	}
	errs <- err
}
