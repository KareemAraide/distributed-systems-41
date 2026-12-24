package main

import (
	"context"
	"fmt"
	"log"
	"path/filepath"

	pb "github.com/KareemAraide/distributed-systems-41/gen/game/v1"
	paxospb "github.com/KareemAraide/distributed-systems-41/gen/paxos/v1"
	"github.com/KareemAraide/distributed-systems-41/internal/grpcsvc"
	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog/impl/consensus"
	"github.com/KareemAraide/distributed-systems-41/pkg/smr"
	"google.golang.org/grpc"
)

type gameNode = smr.Node[*pb.Command, *pb.Result, *pb.Snapshot, AppConfig, ServerConfig]

// useLog installs the selected backend before starting the generic SMR node.
// On restart, the majority still serving the cluster can answer recovery RPCs.
func useLog(ctx context.Context, cl Cluster, gs *grpc.Server, initial *pb.Snapshot) (*gameNode, *consensus.Server, *cluster.Omega, func()) {
	var opt smr.Options
	var omega *cluster.Omega
	var local *consensus.Server
	var closePeers func()
	if alg, _ := cl.Consensus(); alg == "paxos" {
		slot, n := int(cl.Self().Index), cl.Params().Size
		omega = cluster.NewOmega(n)
		dial, closeConns := consensus.DialPeers(cl.Members)
		closePeers = closeConns
		path := filepath.Join(envOr("PAXOS_DATA", "data"), fmt.Sprintf("slot-%d.wal", slot))
		var err error
		local, err = consensus.New(ctx, slot, n, path, dial, omega)
		if err != nil {
			log.Fatalf("open acceptor: %v", err)
		}
		paxospb.RegisterPaxosServer(gs, local)
		rlog.RegisterLocal(local)
		opt.Resubmit = omega.Changes()
		if local.Restarted() {
			log.Print("recovering before serving")
			if err = local.Recover(ctx); err != nil {
				log.Fatalf("recovery: %v", err)
			}
			log.Printf("recovered log through %d", local.Index())
		}
	}
	init := func(context.Context, AppConfig, ServerConfig) (smr.AppSemantics[*pb.Command, *pb.Result, *pb.Snapshot], error) {
		return grpcsvc.Semantics{Initial: initial}, nil
	}
	node, err := smr.StartOn(ctx, cl, init, opt)
	if err != nil {
		log.Fatalf("SMR startup: %v", err)
	}
	return node, local, omega, func() {
		if err := node.Close(context.Background()); err != nil {
			log.Print(err)
		}
		if local != nil {
			if err := local.Close(); err != nil {
				log.Print(err)
			}
			closePeers()
		}
	}
}
