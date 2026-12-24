// Command sequencer is the ordering service of Part III-A: a stand-in for
// consensus that lets N nodes share one log before Part III implements it.
//
// PART III-A — given. It is a separate process (its own container) that
// never crashes: every node proposes to it, it appends the proposals in the
// order they arrive, and it streams the ordered log back to every node. Any
// node, node 0 included, may crash: the order does not depend on the nodes.
//
//	sequencer -etcd http://etcd:2379 [-ns smr] [-grpc :50050]
//
// It serves two services on one port: the Replicated log of Part III
// (rlog.v1.ReplicatedLog, pkg/rlog/impl/sequencer), which the nodes use when etcd
// selects it (smr/consensus/algorithm = sequencer), and the old ordering
// service (sequencer.v1.Sequencer). They are two separate logs.
//
// It publishes its address in etcd (smr/consensus/sequencer) once the
// namespace is initialised, and again whenever its IP changes.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	sequencerv1 "github.com/KareemAraide/distributed-systems-41/gen/sequencer/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
	rlogseq "github.com/KareemAraide/distributed-systems-41/pkg/rlog/impl/sequencer"
	"github.com/KareemAraide/distributed-systems-41/pkg/sequencer"
)

func main() {
	etcd := flag.String("etcd", envOr("ETCD_ENDPOINTS", "http://127.0.0.1:2379"), "etcd endpoints, comma-separated")
	ns := flag.String("ns", envOr("ETCD_NAMESPACE", "smr"), "namespace: keys live under /<ns>/")
	grpcAddr := flag.String("grpc", ":50050", "gRPC listen address")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("[sequencer] listen: %v", err)
	}
	gs := grpc.NewServer()
	sequencerv1.RegisterSequencerServer(gs, sequencer.NewSequencerService())
	rlogv1.RegisterReplicatedLogServer(gs, rlogseq.NewReplicatedLogService())
	go func() { <-ctx.Done(); gs.GracefulStop() }()

	endpoints := strings.Split(*etcd, ",")
	go publish(ctx, endpoints, *ns, lis.Addr().(*net.TCPAddr).Port)

	log.Printf("[sequencer] serving gRPC on %s", lis.Addr())
	if err := gs.Serve(lis); err != nil {
		log.Fatalf("[sequencer] serve: %v", err)
	}
}

// publish writes host:port to smr/consensus/sequencer once the namespace is
// initialised, and again each time the outbound IP changes.
func publish(ctx context.Context, endpoints []string, ns string, port int) {
	adm, err := cluster.NewAdmin(endpoints, ns)
	if err != nil {
		log.Fatalf("[sequencer] etcd: %v", err)
	}
	defer adm.Close()
	for ctx.Err() == nil {
		if err := adm.WaitInitialised(ctx, 0); err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	last := ""
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		if ip, err := cluster.OutboundIP(endpoints[0]); err == nil {
			addr := net.JoinHostPort(ip, fmt.Sprint(port))
			if addr != last {
				if err := adm.SetSequencer(ctx, addr); err == nil {
					log.Printf("[sequencer] published %s", addr)
					last = addr
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// envOr returns the environment variable k, or def when it is unset.
func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
