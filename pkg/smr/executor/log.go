// log.go: Log, the replicated log of Part III-A, used through two channels:
//
//	Propose(op)   in:  ask the cluster to append op to the log
//	Committed()   out: every node receives the same entries, in log order
//
// A Log never looks inside an op; the LogExecutor (logexecutor.go) decides
// what an op means. Two Logs exist: SequencerLog (sequencerlog.go) on the
// Sequencer service, and ReplicatedLog (replicatedlog.go) on the
// ReplicatedLog service of Part III-B.
//
// Part III-A stepping stone: in Part III-B this is refactored into the SMR
// library, where Log becomes smr.RLog[C] (pkg/smr/rlog.go).
//
// PART III — given.

package executor

import "context"

// Shown in the assignment PDF: §VI.3, p. VI.6

// Entry is one committed log entry.
type Entry struct {
	Index uint64 // 1, 2, 3, ... with no gaps
	Op    []byte
}

// Log is a replicated log.
type Log interface {
	// Propose asks the cluster to append op. It returns once the op was
	// accepted for ordering; the op then arrives on Committed() of every
	// node. Propose does not say where: match ops by their content.
	Propose(ctx context.Context, op []byte) error

	// Committed delivers every committed entry exactly once, in index order.
	Committed() <-chan Entry
}
