package main

// PART III-A — given, except TODO 4-7. A node starts with two settings only:
//
//	server -etcd http://etcd:2379 -id n3      (or ETCD_ENDPOINTS=..., NODE_ID=...)
//
// joinCluster claims a slot <num> in etcd and reads the configuration: the
// application's (config/app/, AppConfig) and this server's (config/servers/,
// ServerConfig). useSequencer then puts the service on one log shared by all
// nodes, ordered by the ordering service (a stand-in for consensus that never
// crashes). Part III-B moves it onto the SMR library: useLog, in uselog.go.

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
	"github.com/KareemAraide/distributed-systems-41/pkg/smr/executor"
)

var etcdEndpoints = flag.String("etcd", os.Getenv("ETCD_ENDPOINTS"),
	"etcd endpoints, comma-separated (default $ETCD_ENDPOINTS); empty = no cluster (Part II flags)")

var etcdNamespace = flag.String("ns", envOr("ETCD_NAMESPACE", "smr"),
	"etcd namespace: the cluster's keys live under /<ns>/ (default $ETCD_NAMESPACE or smr)")

// Shown in the assignment PDF: §VI.2, p. VI.2

// AppConfig is T, the application's configuration (config/app/<field>).
type AppConfig struct {
	InitialSnapshot string `json:"initial_snapshot,omitempty"` // prototext file; "" = empty state
}

// ServerConfig is T', one server's configuration: config/servers/default/
// merged with config/servers/server-<id>/.
type ServerConfig struct {
	HTTPPort int `json:"http_port"`
	GRPCPort int `json:"grpc_port"`
}

// Cluster is this node's view of the cluster.
type Cluster = cluster.Cluster[AppConfig, ServerConfig]

// Shown in the assignment PDF: §VI.2, p. VI.3

// joinCluster joins the cluster when -etcd is given, and then replaces the
// listen addresses and -snapshot by the values in etcd. It returns nil
// without -etcd.
func joinCluster(ctx context.Context, id, httpAddr, grpcAddr *string) Cluster {
	if *etcdEndpoints == "" {
		return nil // no -etcd: a Part II server, flags as before
	}

	if v := os.Getenv("NODE_ID"); v != "" && !isSet("id") {
		*id = v
	}
	endpoints := strings.Split(*etcdEndpoints, ",")

	// addr: where the others reach this server, asked again every second
	// (the IP may change, e.g. after a network reconnect).

	addr := func(s ServerConfig) (cluster.NetAddr, error) {
		ip, err := cluster.OutboundIP(endpoints[0])
		return cluster.NetAddr{Hostname: ip, Port: s.GRPCPort}, err
	}
	cl, err := cluster.Join[AppConfig, ServerConfig](ctx, endpoints, *etcdNamespace,
		cluster.ServerID(*id), addr)
	if err != nil {
		log.Printf("[%s] join: %v", *id, err)
		os.Exit(2) // e.g. no free slot: restarting does not help
	}
	app, srv := cl.AppConfig(), cl.ServerConfig()

	// TODO 4: listen on the ports from etcd: set *httpAddr and *grpcAddr
	// (":<port>") from srv.HTTPPort and srv.GRPCPort.

	// TODO 5: start from app.InitialSnapshot, unless -snapshot was given:
	// if it is set and !isSet("snapshot"), flag.Set("snapshot", ...).
	_ = app

	log.Printf("[%s] joined as node %d of %d (REST %d, gRPC %d)",
		*id, cl.Self().Index, cl.Params().Size, srv.HTTPPort, srv.GRPCPort)
	return cl
}

// Shown in the assignment PDF: §VI.3, p. VI.6

// useSequencer is the Part III-A path: the service on executor.LogExecutor,
// over the log ordered by the ordering service (Sequencer service).
// Without it every node runs its own Part II queue, and a write on one node
// is not seen on the others.
func useSequencer(ctx context.Context, cl Cluster) executor.Log {
	// The two channels: propose to the ordering service, receive its log.
	lg := executor.NewSequencerLog(func() (string, error) {
		a, ok := cl.Sequencer() // asked every time: its address may change
		if !ok {
			return "", fmt.Errorf("the ordering service has not published its address yet")
		}
		return a, nil
	})
	go lg.Run(ctx)
	return lg
}

// markReady announces in etcd (cluster/ready/<num>) that this node serves.
func markReady(ctx context.Context, cl Cluster) {

	// TODO 6: mark this node ready in etcd (cl.SetReady); log an error.

}

// leave revokes this node's lease, so the others see it gone at once.
func leave(cl Cluster) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// TODO 7: leave the cluster (cl.Leave): its lease is revoked, so the
	// others see this node gone at once instead of after the TTL.
	_ = ctx

}

// statusHandler serves GET /status: this node, the cluster parameters, every
// node as this node sees it, and the ordering service. Later steps add the
// leader and the log indices.
func statusHandler(id string, cl Cluster) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		st := map[string]any{"id": id}
		if cl != nil {
			st["self"], st["params"], st["nodes"] = cl.Self(), cl.Params(), cl.Members()
			st["app"], st["server"] = cl.AppConfig(), cl.ServerConfig()
			if a, ok := cl.Sequencer(); ok {
				st["sequencer"] = a
			}
			if alg, ep := cl.Consensus(); alg != "" {
				st["consensus"] = map[string]string{"algorithm": alg, "endpoint": ep}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(st)
	}
}

// isSet reports whether flag name was given on the command line.
func isSet(name string) (set bool) {
	flag.Visit(func(f *flag.Flag) { set = set || f.Name == name })
	return
}

// envOr returns the environment variable k, or def when it is unset.
func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
