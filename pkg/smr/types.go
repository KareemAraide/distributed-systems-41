// Package smr is the generic state machine replication library. The app
// developer hands it a state machine (AppSemantics); the library runs every
// command through the Replicated log (pkg/rlog), executes the committed
// commands in log order on every node, and returns each command's result to
// the node that submitted it.
//
//	handler ── node.Execute(cmd) ──▶ RLog.TryAppend(cmd, command_id) ──▶ Replicated log
//	                                 executor goroutine ◀── RLog.Follow ◀──┘
//	handler ◀──────── result ─────── sm.Execute(cmd), on every node
//
// The library never looks inside a command: Cmd, CmdResult and State are the
// app's types, turned into bytes by the marshalings the app provides.
package smr

import "io"

// ---- Marshaling (M stays generic: []byte, a proto.Message, a JSON string, ...) ----

// Marshaler turns a T into its encoding M.
type Marshaler[T, M any] interface{ Marshal(v T) (M, error) }

// Unmarshaler turns an encoding M back into a T.
type Unmarshaler[T, M any] interface{ Unmarshal(m M) (T, error) }

// Marshaling converts T to M and back.
type Marshaling[T, M any] interface {
	Marshaler[T, M]
	Unmarshaler[T, M]
}

// BinaryMarshaler, BinaryUnmarshaler and BinaryMarshaling encode to bytes.
type (
	BinaryMarshaler[T any]   = Marshaler[T, []byte]
	BinaryUnmarshaler[T any] = Unmarshaler[T, []byte]
	BinaryMarshaling[T any]  = Marshaling[T, []byte]
)

// Shown in the assignment PDF: §IX, p. IX.1

// ---- What the app developer provides ----

// AppSemantics is the application implementation passed to the library.
// Cmd = a command, CmdResult = its result (app errors included), State = a
// snapshot of the state.
type AppSemantics[Cmd, CmdResult, State any] interface {
	Tools() AppSemanticsTools[Cmd, CmdResult, State]
	StateMachine() interface {
		Make() (StateMachine[Cmd, CmdResult, State], error)               // a new, empty one
		Restore(state State) (StateMachine[Cmd, CmdResult, State], error) // a new one from a snapshot
	}
}

// AppSemanticsTools are the tools the developer provides (dependency injection).
type AppSemanticsTools[Cmd, CmdResult, State any] struct {
	Marshalings Marshalings[Cmd, CmdResult, State] // used when a value is needed as bytes
}

// Marshalings holds one binary marshaling per app type.
type Marshalings[Cmd, CmdResult, State any] struct {
	State     BinaryMarshaling[State]
	Cmd       BinaryMarshaling[Cmd]
	CmdResult BinaryMarshaling[CmdResult] // forwarded Execute (later), tests, logging
}

// StateMachine is the app's state machine: one instance per node, used only
// by the library's executor goroutine, so it needs no locks.
type StateMachine[Cmd, CmdResult, State any] interface {
	// Execute runs one command: deterministic, all or nothing. App errors
	// (key not found, version mismatch, ...) belong in CmdResult; an error
	// is fatal: the node stops.
	Execute(cmd Cmd) (CmdResult, error)
	TakeSnapshot() (State, error) // the initial state now, compaction later
	io.Closer                     // release allocated resources, if any
}
