// execute.go: what the executors of Part II (executor.go) and Part III
// (logexecutor.go) share. Given.

package executor

import "errors"

// ErrStopped is returned by Submit once Run has returned.
var ErrStopped = errors.New("executor stopped")

// Execute is the app's state machine as one function: it runs cmd on the
// state and returns its result. Only Run calls it, so it needs no lock.
type Execute[C, R any] func(cmd C) R
