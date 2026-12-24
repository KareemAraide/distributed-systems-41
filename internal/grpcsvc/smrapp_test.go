package grpcsvc

// The game on the SMR library, end to end in one process: three nodes
// on the sequencer, reached as "local" (in-process gRPC), with a fake
// cluster in place of etcd.

import (
	"context"
	"fmt"

	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/KareemAraide/distributed-systems-41/gen/game/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog/impl/sequencer"
	"github.com/KareemAraide/distributed-systems-41/pkg/smr"
)

type appCfg struct{}
type srvCfg struct{}

// fakeCluster answers what smr.StartOn asks for; every other method panics.
type fakeCluster struct {
	cluster.Cluster[appCfg, srvCfg]
	id string
}

func (f fakeCluster) Self() cluster.Member        { return cluster.Member{ID: cluster.ServerID(f.id)} }
func (f fakeCluster) AppConfig() appCfg           { return appCfg{} }
func (f fakeCluster) ServerConfig() srvCfg        { return srvCfg{} }
func (f fakeCluster) Consensus() (string, string) { return "sequencer", "local" }

func initGame(context.Context, appCfg, srvCfg) (smr.AppSemantics[*pb.Command, *pb.Result, *pb.Snapshot], error) {
	return Semantics{}, nil
}

func TestGameOnSMR(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rlog.RegisterLocal(sequencer.NewReplicatedLogService())
	defer rlog.RegisterLocal(nil)
	var services []*Server
	for i := range 3 {
		id := fmt.Sprintf("n%d", i+1)
		n, err := smr.StartOn(ctx, fakeCluster{id: id}, initGame, smr.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close(context.Background())
		services = append(services, NewWith(id, SubmitFunc(n.Execute)))
	}
	var wg sync.WaitGroup
	for _, s := range services {
		for range 20 {
			wg.Go(func() {
				_, err := s.CreateGame(ctx, &pb.CreateGameRequest{Name: "game creator"})
				if err != nil {
					t.Error(err)
				}
			})
		}
	}
	wg.Wait()
	ids := make([]string, 60)
	for i := range ids {
		ids[i] = fmt.Sprintf("game-%d", i+1)
	}
	var first *pb.Result
	for _, s := range services {
		got, err := s.run(ctx, gamesCommand(&pb.GetGamesRequest{GameIds: ids}))
		if err != nil || len(got.GetGames()) != 60 {
			t.Fatalf("read on %s: %v", s.NodeID, err)
		}
		if first != nil && !proto.Equal(first, got) {
			t.Fatal("replicas disagree")
		}
		first = got
	}
}
