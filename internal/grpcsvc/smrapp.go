package grpcsvc

import (
	"context"

	pb "github.com/KareemAraide/distributed-systems-41/gen/game/v1"
	"github.com/KareemAraide/distributed-systems-41/internal/sm"
	"github.com/KareemAraide/distributed-systems-41/pkg/smr"
)

type SubmitFunc func(context.Context, *pb.Command) (*pb.Result, error)

func (f SubmitFunc) Submit(ctx context.Context, cmd *pb.Command) (*pb.Result, error) {
	return f(ctx, cmd)
}

type gameMachine = smr.StateMachine[*pb.Command, *pb.Result, *pb.Snapshot]

// Semantics is the only game-specific piece of the SMR stack.
type Semantics struct{ Initial *pb.Snapshot }

func (Semantics) Tools() smr.AppSemanticsTools[*pb.Command, *pb.Result, *pb.Snapshot] {
	return smr.AppSemanticsTools[*pb.Command, *pb.Result, *pb.Snapshot]{
		Marshalings: smr.Marshalings[*pb.Command, *pb.Result, *pb.Snapshot]{
			State: protoCodec[*pb.Snapshot]{}, Cmd: protoCodec[*pb.Command]{}, CmdResult: protoCodec[*pb.Result]{},
		},
	}
}
func (a Semantics) StateMachine() interface {
	Make() (gameMachine, error)
	Restore(*pb.Snapshot) (gameMachine, error)
} {
	return a
}
func (a Semantics) Make() (gameMachine, error) {
	if a.Initial == nil {
		return &machine{state: sm.NewState()}, nil
	}
	return a.Restore(a.Initial)
}
func (Semantics) Restore(s *pb.Snapshot) (gameMachine, error) {
	if err := sm.ValidateSnapshot(s); err != nil {
		return nil, err
	}
	state, applied := sm.Restore(s)
	return &machine{state, applied}, nil
}

type machine struct {
	state   *pb.State
	applied int64
}

func (m *machine) Execute(c *pb.Command) (*pb.Result, error) {
	m.applied++
	return sm.Execute(m.state, c), nil
}
func (m *machine) TakeSnapshot() (*pb.Snapshot, error) {
	return sm.TakeSnapshot(m.state, m.applied), nil
}
func (m *machine) Close() error { return nil }
