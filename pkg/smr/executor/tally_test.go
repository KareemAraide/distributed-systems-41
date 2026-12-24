// tally_test.go: the toy state machine that the executor tests of Part II and
// Part III run. Given.

package executor

import (
	"fmt"
	"strings"
)

// tally is the tests' state machine: a counter and a list.
//
//	"inc"    adds 1 to the counter    -> "n=<counter>"
//	"get"    reads the counter        -> "n=<counter>"
//	"add X"  appends X to the list    -> "X@<position, from 1>"
type tally struct {
	n    int
	list []string
}

// Execute runs one command on t.
func (t *tally) Execute(cmd string) string {
	switch {
	case cmd == "inc":
		t.n++
	case strings.HasPrefix(cmd, "add "):
		t.list = append(t.list, cmd[4:])
		return fmt.Sprintf("%s@%d", cmd[4:], len(t.list))
	}
	return fmt.Sprintf("n=%d", t.n)
}
