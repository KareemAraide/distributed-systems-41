package main

import (
	"context"
	pb "github.com/KareemAraide/distributed-systems-41/gen/game/v1"
	"github.com/KareemAraide/distributed-systems-41/internal/grpcsvc"
	"github.com/KareemAraide/distributed-systems-41/pkg/smr"
	"log"
)

type gameNode = smr.Node[*pb.Command, *pb.Result, *pb.Snapshot, AppConfig, ServerConfig]

func useLog(ctx context.Context, cl Cluster, initial *pb.Snapshot, opt smr.Options) *gameNode {
	init := func(context.Context, AppConfig, ServerConfig) (smr.AppSemantics[*pb.Command, *pb.Result, *pb.Snapshot], error) {
		return grpcsvc.Semantics{Initial: initial}, nil
	}
	node, err := smr.StartOn(ctx, cl, init, opt)
	if err != nil {
		log.Fatalf("SMR startup: %v", err)
	}
	return node
}
