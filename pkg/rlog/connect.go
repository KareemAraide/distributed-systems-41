// connect.go: Connect, a client of the Replicated log that etcd selects
// (smr/consensus/endpoint), and RegisterLocal for the in-process consensus.

package rlog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/test/bufconn"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
)

// Endpoint kinds: the values of smr/consensus/endpoint.
const (
	EndpointLocal  = "local"  // the ReplicatedLog of this process (RegisterLocal), in-process
	EndpointMember = "member" // any alive member's gRPC address
	EndpointLeader = "leader" // the leader's gRPC address
	EndpointAddr   = "addr"   // addr:<host>:<port>
	EndpointAny    = "any"    // any:<h1>:<p1>,<h2>:<p2>: the first that answers
)

// Endpoint is a parsed smr/consensus/endpoint value.
type Endpoint struct {
	Kind  string   // one of the Endpoint* constants
	Addrs []string // host:port, for addr (one) and any (one or more)
}

// ParseEndpoint parses local | member | leader | addr:<host>:<port> |
// any:<h1>:<p1>,<h2>:<p2>.
func ParseEndpoint(s string) (Endpoint, error) {
	kind, rest, _ := strings.Cut(s, ":")
	switch kind {
	case EndpointLocal, EndpointMember, EndpointLeader:
		if rest != "" {
			return Endpoint{}, fmt.Errorf("endpoint %q: %s takes no address", s, kind)
		}
		return Endpoint{Kind: kind}, nil
	case EndpointAddr, EndpointAny:
		addrs := strings.Split(rest, ",")
		if kind == EndpointAddr && len(addrs) != 1 {
			return Endpoint{}, fmt.Errorf("endpoint %q: addr takes one host:port", s)
		}
		for _, a := range addrs {
			if _, _, err := net.SplitHostPort(a); err != nil || a == "" {
				return Endpoint{}, fmt.Errorf("endpoint %q: bad host:port %q", s, a)
			}
		}
		return Endpoint{Kind: kind, Addrs: addrs}, nil
	}
	return Endpoint{}, fmt.Errorf("endpoint %q: want local, member, leader, addr:<host>:<port> or any:<h:p>,...", s)
}

// --- the local (in-process) ReplicatedLog ----------------------------------

var local struct {
	sync.Mutex
	srv rlogv1.ReplicatedLogServer
}

// RegisterLocal makes srv the ReplicatedLog that endpoint "local" reaches:
// the consensus of this node (pkg/rlog/impl/consensus), in the same process.
func RegisterLocal(srv rlogv1.ReplicatedLogServer) {
	local.Lock()
	defer local.Unlock()
	local.srv = srv
}

// DialLocal returns an in-process (bufconn) client of the ReplicatedLog
// given to RegisterLocal. Closing the Closer stops the in-process server.
func DialLocal() (rlogv1.ReplicatedLogClient, io.Closer, error) {
	local.Lock()
	srv := local.srv
	local.Unlock()
	if srv == nil {
		return nil, nil, errors.New("rlog: endpoint local, but no ReplicatedLog was registered in this process (rlog.RegisterLocal)")
	}
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	rlogv1.RegisterReplicatedLogServer(gs, srv)
	go gs.Serve(lis)
	conn, err := grpc.NewClient("passthrough:///local",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		gs.Stop()
		return nil, nil, err
	}
	return rlogv1.NewReplicatedLogClient(conn), closerFunc(func() error { err := conn.Close(); gs.Stop(); return err }), nil
}

type closerFunc func() error

func (f closerFunc) Close() error { return f() }

// --- Connect ---------------------------------------------------------------

// RefreshEvery is how often Connect re-reads addresses that may change
// (member, leader, and the sequencer's published address).
var RefreshEvery = 500 * time.Millisecond

// Connect returns a client of the Replicated log that etcd selects
// (smr/consensus/algorithm and smr/consensus/endpoint, read once), and a
// Closer that ends it. The SMR library calls only this; it never reads those
// keys itself. Without smr/consensus/endpoint it falls back to the address
// the sequencer publishes (smr/consensus/sequencer).
//
// For member and leader the target follows the cluster: gRPC tries the
// current addresses and fails over when one stops answering (calls then
// fail with UNAVAILABLE; retry them).
func Connect[A, S any](ctx context.Context, cl cluster.Cluster[A, S]) (rlogv1.ReplicatedLogClient, io.Closer, error) {
	alg, ep := cl.Consensus()
	if ep == "" {
		return dialDynamic(func() []string {
			if a, ok := cl.Sequencer(); ok {
				return []string{a}
			}
			return nil
		})
	}
	e, err := ParseEndpoint(ep)
	if err != nil {
		return nil, nil, err
	}
	switch e.Kind {
	case EndpointLocal:
		return DialLocal()
	case EndpointAddr, EndpointAny:
		return dialDynamic(func() []string { return e.Addrs })
	case EndpointMember:
		return dialDynamic(func() []string { return memberAddrs(cl, false) })
	case EndpointLeader:
		return dialDynamic(func() []string { return memberAddrs(cl, true) })
	}
	return nil, nil, fmt.Errorf("rlog: algorithm %q: unsupported endpoint %q", alg, ep)
}

// memberAddrs lists the alive members' addresses, this node first. With
// leaderOnly, only the leader's.
//
// The legacy leader endpoint uses the first live slot. The Paxos deployment
// selects endpoint local and resolves the actual leader through Omega.
func memberAddrs[A, S any](cl cluster.Cluster[A, S], leaderOnly bool) []string {
	self := cl.Self()
	var addrs []string
	for _, m := range cl.Members() { // index order
		if !m.Alive || m.Addr.Hostname == "" {
			continue
		}
		if leaderOnly {
			return []string{m.Addr.String()}
		}
		if m.ID == self.ID {
			addrs = append([]string{m.Addr.String()}, addrs...)
		} else {
			addrs = append(addrs, m.Addr.String())
		}
	}
	return addrs
}

// dialDynamic opens one gRPC connection whose addresses come from addrs(),
// asked again every RefreshEvery; pick_first uses the first that answers.
func dialDynamic(addrs func() []string) (rlogv1.ReplicatedLogClient, io.Closer, error) {
	r := manual.NewBuilderWithScheme("rlog")
	cur := addrs()
	r.InitialState(state(cur))
	conn, err := grpc.NewClient("rlog:///consensus", grpc.WithResolvers(r),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}
	conn.Connect()
	done := make(chan struct{})
	t := time.NewTicker(RefreshEvery)
	go func() {
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				if next := addrs(); !slices.Equal(next, cur) {
					cur = next
					r.UpdateState(state(cur))
				}
			}
		}
	}()
	var once sync.Once
	return rlogv1.NewReplicatedLogClient(conn), closerFunc(func() error {
		once.Do(func() { close(done) })
		return conn.Close()
	}), nil
}

// state is the resolver state that lists addrs.
func state(addrs []string) resolver.State {
	s := resolver.State{}
	for _, a := range addrs {
		s.Addresses = append(s.Addresses, resolver.Address{Addr: a})
	}
	return s
}
