package grpcsvc

import (
	"context"

	pb "github.com/KareemAraide/distributed-systems-41/gen/game/v1"
	"github.com/KareemAraide/distributed-systems-41/internal/sm"
	"github.com/KareemAraide/distributed-systems-41/pkg/smr/executor"
	"google.golang.org/protobuf/proto"
)

type protoCodec[T proto.Message] struct{}

func (protoCodec[T]) Marshal(v T) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(v)
}
func (protoCodec[T]) Unmarshal(data []byte) (T, error) {
	var v T
	v = v.ProtoReflect().Type().New().Interface().(T)
	return v, proto.Unmarshal(data, v)
}

// NewLogExecutor applies each proposal to a private copy of the game state.
func NewLogExecutor(ctx context.Context, id string, state *pb.State, lg executor.Log) *executor.LogExecutor[*pb.Command, *pb.Result] {
	e := executor.NewLogExecutor(id, lg, protoCodec[*pb.Command]{}, func(cmd *pb.Command) *pb.Result { return sm.Execute(state, cmd) })
	go e.Run(ctx)
	return e
}
