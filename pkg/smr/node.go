package smr

// node.go: what the app developer calls. Start joins the cluster, lets the
// app build its state machine from its config (AppInit), connects to the
// Replicated log that etcd selects, catches up, and returns a Node whose
// Execute runs commands on every node.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	rlogv1 "github.com/KareemAraide/distributed-systems-41/gen/rlog/v1"
	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
	"github.com/KareemAraide/distributed-systems-41/pkg/rlog"
)

// AppInit builds the app's AppSemantics from its configuration (etcd
// config/app/ and this server's config). It runs inside Start, after the
// library joined the cluster and before any state machine exists; the app
// captures there whatever it needs.
type AppInit[Cmd, CmdResult, State, A, S any] func(ctx context.Context, app A, srv S) (AppSemantics[Cmd, CmdResult, State], error)

// Config is what Start needs to join the cluster.
type Config[S any] struct {
	Endpoints []string                         // etcd
	Namespace string                           // e.g. "smr"
	ID        cluster.ServerID                 // this server
	Addr      func(S) (cluster.NetAddr, error) // the address to publish, from the server config
	Options
}

// Options apply to Start and StartOn.
type Options struct {
	// Initial, if set, is a marshaled State to start from (Restore instead
	// of Make), e.g. the application's initial snapshot.
	Initial []byte
	// Resubmit, if set, are extra signals to resend the commands not yet
	// committed (e.g. leader failure detected). A failed append always is one.
	Resubmit <-chan struct{}
}

// Node is one server of the replicated app.
type Node[Cmd, CmdResult, State, A, S any] struct {
	*replica[Cmd, CmdResult, State] // Execute, Applied
	cl                              cluster.Cluster[A, S]
	conn                            io.Closer // the Replicated log connection
	cancel                          context.CancelFunc
	leave                           bool // Start joined, so Close leaves
}

// Start joins the cluster and starts the node (StartOn).
func Start[Cmd, CmdResult, State, A, S any](ctx context.Context, cfg Config[S], init AppInit[Cmd, CmdResult, State, A, S]) (*Node[Cmd, CmdResult, State, A, S], error) {
	cl, err := cluster.Join[A, S](ctx, cfg.Endpoints, cfg.Namespace, cfg.ID, cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("smr: join: %w", err)
	}
	n, err := StartOn(ctx, cl, init, cfg.Options)
	if err != nil {
		cl.Leave(context.Background())
		return nil, err
	}
	n.leave = true
	return n, nil
}

// StartOn starts the node on a cluster the caller already joined: it builds
// the app (init), connects to the Replicated log that etcd selects
// (smr/consensus/*), replays the log and returns once caught up.
func StartOn[Cmd, CmdResult, State, A, S any](ctx context.Context, cl cluster.Cluster[A, S], init AppInit[Cmd, CmdResult, State, A, S], opt Options) (*Node[Cmd, CmdResult, State, A, S], error) {
	c, conn, err := rlog.Connect(ctx, cl)
	if err != nil {
		return nil, fmt.Errorf("smr: connect to the replicated log: %w", err)
	}
	n, err := startOnLog(ctx, cl, c, init, opt)
	if err != nil {
		conn.Close()
		return nil, err
	}
	n.conn = conn
	return n, nil
}

// startOnLog is StartOn on a given log client (tests: the in-process sequencer).
func startOnLog[Cmd, CmdResult, State, A, S any](ctx context.Context, cl cluster.Cluster[A, S], c rlogv1.ReplicatedLogClient, init AppInit[Cmd, CmdResult, State, A, S], opt Options) (*Node[Cmd, CmdResult, State, A, S], error) {
	app, err := init(ctx, cl.AppConfig(), cl.ServerConfig())
	if err != nil {
		return nil, fmt.Errorf("smr: app init: %w", err)
	}
	tools := app.Tools()
	var sm StateMachine[Cmd, CmdResult, State]
	if opt.Initial != nil {
		st, err := tools.Marshalings.State.Unmarshal(opt.Initial)
		if err != nil {
			return nil, fmt.Errorf("smr: initial state: %w", err)
		}
		sm, err = app.StateMachine().Restore(st)
		if err != nil {
			return nil, fmt.Errorf("smr: restore: %w", err)
		}
	} else if sm, err = app.StateMachine().Make(); err != nil {
		return nil, fmt.Errorf("smr: make: %w", err)
	}

	// The node's goroutines live until Close, not until Start's ctx ends.
	life, cancel := context.WithCancel(context.Background())
	lg := Marshaled(Resubmit(life, FromClient(c), opt.Resubmit), tools.Marshalings.Cmd)
	client := fmt.Sprintf("%s@%d", cl.Self().ID, time.Now().UnixNano())
	r := newReplica(lg, sm, client)
	n := &Node[Cmd, CmdResult, State, A, S]{replica: r, cl: cl, cancel: cancel}

	ready := make(chan error, 1)
	go func() { ready <- r.start(life) }() // catch up
	select {
	case err = <-ready:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		cancel()
		sm.Close()
		return nil, fmt.Errorf("smr: catch up: %w", err)
	}
	return n, nil
}

// AppConfig is the app config from etcd (config/app/), fixed after Start.
func (n *Node[Cmd, CmdResult, State, A, S]) AppConfig() A { return n.cl.AppConfig() }

// ServerConfig is this server's config (default merged with server-<id>).
func (n *Node[Cmd, CmdResult, State, A, S]) ServerConfig() S { return n.cl.ServerConfig() }

// Cluster is the cluster view: members, events, readiness.
func (n *Node[Cmd, CmdResult, State, A, S]) Cluster() cluster.Cluster[A, S] { return n.cl }

// Done is closed when the node stops: Close, or a fatal error (Err).
func (n *Node[Cmd, CmdResult, State, A, S]) Done() <-chan struct{} { return n.stopped }

// Err says why the node stopped (nil while it runs, or after Close).
func (n *Node[Cmd, CmdResult, State, A, S]) Err() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.cause
}

// Snapshot returns the state and the index of the last entry it includes.
func (n *Node[Cmd, CmdResult, State, A, S]) Snapshot() (State, uint64, error) { return n.snapshot() }

// Close stops the node: the executor goroutine, the state machine, the log
// connection, and (if Start joined) the cluster membership.
func (n *Node[Cmd, CmdResult, State, A, S]) Close(ctx context.Context) error {
	n.cancel()
	select {
	case <-n.stopped:
	case <-ctx.Done():
		return ctx.Err()
	}
	errs := []error{n.sm.Close()}
	if n.conn != nil {
		errs = append(errs, n.conn.Close())
	}
	if n.leave {
		errs = append(errs, n.cl.Leave(ctx))
	}
	return errors.Join(errs...)
}
