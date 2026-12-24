// Package cluster keeps the cluster configuration in etcd and a typed, live
// copy of it (ClusterState) in every process.
//
// PART III-A — A node starts with two settings only, the etcd
// endpoints and its server id; everything else is in etcd, under one
// namespace /<ns>/ (default /smr/), described by meta/schema/spec:
//
//	meta/schema/        version, min_reader, spec, app_spec, app_server_spec
//	config/app/         the app's configuration T, one JSON field per key
//	config/servers/     T' for every server (default/) and per server (server-<id>/)
//	cluster/            size, size._zero_padding, ttl (admin, smrctl);
//	                    nodes/<num> = <id> (claimed), liveness/<num>, ready/<num> (leased)
//	membership/servers/ server-<id>/net.hostname + net.port (current address)
//	smr/                the SMR library (Part III-A: consensus/sequencer)
//
// etcd holds configuration only, never client data. Callers use the Cluster
// interface: Join, then Members and Subscribe for changes.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/url"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/namespace"
)

// Shown in the assignment PDF: §VI.2, p. VI.5

// Cluster is everything a node needs from etcd.
// A is the app config type T, S the per-server config type T'.
type Cluster[A, S any] interface {
	Self() Member
	Params() Params    // size, padding, ttl (fixed after Join)
	AppConfig() A      // config/app/ (fixed after Join)
	ServerConfig() S   // default merged with server-<id> (fixed after Join)
	Members() []Member // current view (a copy), index order
	Quorum() int       // size/2 + 1

	// Subscribe returns a channel of changes after the current view, in
	// revision order. Each subscriber has its own buffered channel; a full
	// channel blocks the watch, so no event is lost.
	Subscribe(ctx context.Context) <-chan Event

	SetReady(ctx context.Context, ready bool) error // put / delete cluster/ready/<num>
	WaitReadyQuorum(ctx context.Context) error      // startup barrier
	Leave(ctx context.Context) error                // revoke the lease, stop watching

	Sequencer() (string, bool)               // smr/consensus/sequencer, if published
	Consensus() (algorithm, endpoint string) // smr/consensus/{algorithm,endpoint}; "" if unset

	Client() *clientv3.Client // for your own keys (Part III), not namespaced
	Namespace() string        // "/<ns>/"
}

// EventKind classifies a change.
type EventKind int

const (
	SlotClaimed  EventKind = iota // PUT    cluster/nodes/<num>
	SlotFreed                     // DELETE cluster/nodes/<num> (admin)
	PeerAddr                      // PUT    membership/servers/server-<id>/net.*
	NodeAlive                     // PUT    cluster/liveness/<num>
	NodeCrashed                   // DELETE cluster/liveness/<num> (lease expired or revoked)
	NodeReady                     // PUT    cluster/ready/<num>
	NodeNotReady                  // DELETE cluster/ready/<num>
)

// Event is one change; Member is the node after all changes of that revision.
type Event struct {
	Kind   EventKind
	Member Member
	Rev    int64
}

var kindNames = [...]string{"SlotClaimed", "SlotFreed", "PeerAddr", "NodeAlive", "NodeCrashed", "NodeReady", "NodeNotReady"}

func (k EventKind) String() string { return kindNames[k] }

var (
	ErrNotInitialised = errors.New("cluster: namespace not initialised (smrctl config init)")
	ErrSchemaTooNew   = errors.New("cluster: schema needs a newer reader")
	ErrNoSlot         = errors.New("cluster: no free slot (spare server)")
)

// subscriber is one Subscribe call: its events go to ch until ctx ends.
type subscriber struct {
	ctx context.Context
	ch  chan Event
}

type etcdCluster[A, S any] struct {
	cli     *clientv3.Client
	ns      string
	kv      clientv3.KV      // namespaced: keys relative to /<ns>/
	w       clientv3.Watcher // namespaced
	lost    chan struct{}
	leaseMu sync.Mutex
	ready   bool
	lease   clientv3.LeaseID
	self    NodeIndx
	id      ServerID
	srvCfg  S
	addrFn  func(S) (NetAddr, error)
	cancel  context.CancelFunc

	mu      sync.RWMutex
	st      *ClusterState[A, S]
	subs    map[*subscriber]struct{}
	changed chan struct{} // closed and replaced after every applied revision
}

// Join connects (waiting up to 30 s for etcd and for smrctl config init),
// checks the schema, claims a slot, publishes addr(T') and starts the lease
// and the watch. The node is then alive but not ready: call SetReady once it
// serves. addr is asked again every second, and a changed address (e.g. a
// new IP after a reconnect) is published again.
func Join[A, S any](ctx context.Context, endpoints []string, ns string, id ServerID,
	addr func(S) (NetAddr, error)) (Cluster[A, S], error) {
	cli, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	pfx := "/" + ns + "/"
	c := &etcdCluster[A, S]{
		cli:     cli,
		lost:    make(chan struct{}, 1),
		ns:      pfx,
		kv:      namespace.NewKV(cli.KV, pfx),
		w:       namespace.NewWatcher(cli.Watcher, pfx),
		id:      id,
		addrFn:  addr,
		subs:    map[*subscriber]struct{}{},
		changed: make(chan struct{}),
	}
	if err := c.join(ctx); err != nil {
		cli.Close()
		return nil, err
	}
	return c, nil
}

// join claims a free slot, starts the lease and publishes this server's
// address, all against one consistent read of the namespace.
func (c *etcdCluster[A, S]) join(ctx context.Context) error {
	// 1. One read of the whole namespace: everything at the same revision R.
	st, err := loadWait[A, S](ctx, c.kv, 30*time.Second)
	if err != nil {
		return err
	}
	if !st.Schema.CanRead() {
		return fmt.Errorf("%w: min_reader %d > %d", ErrSchemaTooNew, st.Schema.MinReader, SchemaVersion)
	}
	if c.srvCfg, err = st.ServerConfig(c.id); err != nil {
		return err
	}
	// 2. Slot: own slot back, else random tries, then a shuffled scan.
	if c.self, err = claimSlot(ctx, c.kv, st, c.id, rand.N[int]); err != nil {
		return err
	}
	st.Slots[c.self] = c.id
	// 3. Address: both keys in one transaction.
	a, err := c.addrFn(c.srvCfg)
	if err != nil {
		return err
	}
	if err := c.publishAddr(ctx, a); err != nil {
		return err
	}
	st.Addrs[c.id] = a
	// 4. Lease owned by this node: liveness now, ready later.
	wctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	if err := c.startLease(ctx, wctx, st.Params); err != nil {
		cancel()
		return err
	}
	st.Alive[c.self] = true
	delete(st.Ready, c.self)
	c.st = st
	// 5. Watch from R+1 (our own writes arrive as events too; applying them is idempotent).
	go c.maintainLease(wctx, st.Params)
	go c.watch(wctx, st.Rev+1)
	go c.republish(wctx, a)
	log.Printf("[%s] joined as node %d of %d at %v", c.id, c.self, st.Params.Size, a)
	return nil
}

// load reads the whole namespace in one Get (one revision) and decodes it.
func load[A, S any](ctx context.Context, kv clientv3.KV) (*ClusterState[A, S], error) {
	resp, err := kv.Get(ctx, "", clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	return decodeState[A, S](resp.Kvs, resp.Header.Revision)
}

// loadWait retries load while etcd does not answer or the namespace is not
// initialised yet: in Docker, etcd and smrctl may come after the node.
func loadWait[A, S any](ctx context.Context, kv clientv3.KV, limit time.Duration) (*ClusterState[A, S], error) {
	deadline := time.Now().Add(limit)
	for wait := 100 * time.Millisecond; ; wait = min(2*wait, 2*time.Second) {
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		st, err := load[A, S](sctx, kv)
		cancel()
		if err == nil {
			return st, nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, err
		}
		time.Sleep(wait)
	}
}

// publishAddr writes this server's address under membership/servers/.
func (c *etcdCluster[A, S]) publishAddr(ctx context.Context, a NetAddr) error {

	_, err := c.kv.Txn(ctx).Then(clientv3.OpPut(hostnameKey(c.id), a.Hostname),
		clientv3.OpPut(portKey(c.id), fmt.Sprint(a.Port))).Commit()
	return err
}

// republish asks addr every second and publishes it again when it changed.
func (c *etcdCluster[A, S]) republish(ctx context.Context, last NetAddr) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		a, err := c.addrFn(c.srvCfg)
		if err != nil || a == last {
			continue // unchanged, or no route now (e.g. isolated): try again later
		}
		if c.publishAddr(ctx, a) == nil {
			last = a
		}
	}
}

// startLease grants the lease that keeps cluster/liveness/<num> alive and
// keeps it alive in the background.
func (c *etcdCluster[A, S]) startLease(ctx, life context.Context, p Params) error {
	g, err := c.cli.Grant(ctx, int64(p.TTL/time.Second))
	if err != nil {
		return err
	}
	c.leaseMu.Lock()
	defer c.leaseMu.Unlock()
	ops := []clientv3.Op{clientv3.OpPut(p.IndexKey(PrefixLiveness, c.self), time.Now().UTC().Format(time.RFC3339), clientv3.WithLease(g.ID))}
	if c.ready {
		ops = append(ops, clientv3.OpPut(p.IndexKey(PrefixReady, c.self), string(c.id), clientv3.WithLease(g.ID)))
	} else {
		// An immediate restart can precede expiration of the previous process's lease.
		ops = append(ops, clientv3.OpDelete(p.IndexKey(PrefixReady, c.self)))
	}
	if _, err = c.kv.Txn(ctx).Then(ops...).Commit(); err != nil {
		return err
	}
	ka, err := c.cli.KeepAlive(life, g.ID)
	if err != nil {
		return err
	}
	c.lease = g.ID
	go func() {
		for range ka {
		}
		if life.Err() == nil {
			select {
			case c.lost <- struct{}{}:
			default:
			}
		}
	}()
	return nil
}

// A long pause can outlast the lease. Reattach both ephemeral keys on return.
func (c *etcdCluster[A, S]) maintainLease(ctx context.Context, p Params) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.cli.Ctx().Done():
			return
		case <-c.lost:
		}
		for ctx.Err() == nil && c.cli.Ctx().Err() == nil {
			attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := c.startLease(attempt, ctx, p)
			cancel()
			if err == nil {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
}

// Shown in the assignment PDF: §VI.2, p. VI.3

// claimSlot returns the server's slot: its own (recovery), else one of
// K random create-only tries, K ~ U{1 … ⌈log2 N⌉+1}, else a shuffled scan.
// randN(n) returns a random int in [0, n) (injected for tests).
func claimSlot[A, S any](ctx context.Context, kv clientv3.KV, st *ClusterState[A, S],
	id ServerID, randN func(int) int) (NodeIndx, error) {
	if i, ok := st.IndexOf(id); ok {
		return i, nil
	}
	n := st.Params.Size
	try := func(i NodeIndx) (bool, error) {
		key := st.Params.IndexKey(PrefixSlots, i)

		res, err := kv.Txn(ctx).If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
			Then(clientv3.OpPut(key, string(id))).Commit()
		if err != nil {
			return false, err
		}
		return res.Succeeded, nil
	}
	for range 1 + randN(ceilLog2(n)+1) {
		i := NodeIndx(randN(n))
		if ok, err := try(i); err != nil || ok {
			return i, err
		}
	}
	resp, err := kv.Get(ctx, PrefixSlots, clientv3.WithPrefix())
	if err != nil {
		return -1, err
	}
	taken := map[NodeIndx]bool{}
	for _, kv := range resp.Kvs {
		if i, ok := parseIndex(string(kv.Key), PrefixSlots); ok {
			taken[i] = true
		}
	}
	var free []NodeIndx
	for i := NodeIndx(0); int(i) < n; i++ {
		if !taken[i] {
			free = append(free, i)
		}
	}
	for j := len(free) - 1; j > 0; j-- { // Fisher–Yates shuffle
		r := randN(j + 1)
		free[j], free[r] = free[r], free[j]
	}
	for _, i := range free {
		if ok, err := try(i); err != nil || ok {
			return i, err
		}
	}
	return -1, ErrNoSlot
}

// ceilLog2 is the smallest l with 2^l >= n.
func ceilLog2(n int) int {
	l := 0
	for 1<<l < n {
		l++
	}
	return l
}

// watch keeps the state current and feeds subscribers until ctx ends.
func (c *etcdCluster[A, S]) watch(ctx context.Context, from int64) {
	for ctx.Err() == nil {
		wctx, cancel := context.WithCancel(ctx) // one per attempt, so a restart drops the old stream
		for resp := range c.w.Watch(wctx, "", clientv3.WithPrefix(), clientv3.WithRev(from)) {
			if resp.CompactRevision != 0 { // history gone: reload, emit the differences
				if rev, err := c.reload(ctx); err != nil {
					log.Printf("[%s] reload: %v", c.id, err)
					time.Sleep(time.Second)
				} else {
					from = rev + 1
				}
				break
			}
			if err := resp.Err(); err != nil {
				log.Printf("[%s] watch: %v", c.id, err)
				continue
			}
			c.applyEvents(resp.Events)
			from = resp.Header.Revision + 1
		}
		cancel()
	}
}

// applyEvents applies one watch response. All changes of one revision (one
// txn) are applied before any event is published, so a PeerAddr event never
// shows a new hostname with an old port.
func (c *etcdCluster[A, S]) applyEvents(evs []*clientv3.Event) {
	type change struct {
		kind EventKind
		idx  NodeIndx
		id   ServerID
		rev  int64
	}
	var changes []change
	c.mu.Lock()
	for _, ev := range evs {
		c.st.Rev = ev.Kv.ModRevision
		kind, i, id, ok := c.st.applyKey(string(ev.Kv.Key), ev.Kv.Value, ev.Type == clientv3.EventTypeDelete)
		if !ok {
			continue // meta/ and config/ are fixed after Join; unknown keys are ignored
		}
		ch := change{kind, i, id, ev.Kv.ModRevision}
		if n := len(changes); kind == PeerAddr && n > 0 && changes[n-1] == ch {
			continue // hostname + port of one txn → one event
		}
		changes = append(changes, ch)
	}
	out := make([]Event, len(changes))
	for j, ch := range changes {
		m := c.st.Member(ch.idx)
		if ch.kind == PeerAddr {
			if _, slotted := c.st.IndexOf(ch.id); !slotted {
				m = Member{Index: -1, ID: ch.id, Addr: c.st.Addrs[ch.id]}
			}
		}
		if ch.kind == SlotFreed {
			m.ID = ch.id
		}
		out[j] = Event{Kind: ch.kind, Member: m, Rev: ch.rev}
	}
	c.notifyLocked()
	c.mu.Unlock()
	c.publish(out)
}

// reload re-reads everything after a compaction and emits what changed.
func (c *etcdCluster[A, S]) reload(ctx context.Context) (int64, error) {
	st, err := load[A, S](ctx, c.kv)
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	old := c.st
	st.App, st.ServerDefault, st.ServerOverrides = old.App, old.ServerDefault, old.ServerOverrides // fixed after Join
	c.st = st
	var out []Event
	emit := func(k EventKind, m Member) { out = append(out, Event{Kind: k, Member: m, Rev: st.Rev}) }
	for i := NodeIndx(0); int(i) < st.Params.Size; i++ {
		was, now := old.Member(i), st.Member(i)
		switch {
		case was.ID != now.ID && now.ID != "":
			emit(SlotClaimed, now)
		case was.ID != "" && now.ID == "":
			emit(SlotFreed, was)
		}
		if was.Addr != now.Addr && now.ID != "" {
			emit(PeerAddr, now)
		}
		if was.Alive != now.Alive {
			emit(map[bool]EventKind{true: NodeAlive, false: NodeCrashed}[now.Alive], now)
		}
		if was.Ready != now.Ready {
			emit(map[bool]EventKind{true: NodeReady, false: NodeNotReady}[now.Ready], now)
		}
	}
	c.notifyLocked()
	c.mu.Unlock()
	c.publish(out)
	return st.Rev, nil
}

// notifyLocked wakes everyone waiting for a change; c.mu must be held.
func (c *etcdCluster[A, S]) notifyLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// publish hands evs to every live subscriber.
func (c *etcdCluster[A, S]) publish(evs []Event) {
	c.mu.RLock()
	subs := make([]*subscriber, 0, len(c.subs))
	for s := range c.subs {
		subs = append(subs, s)
	}
	c.mu.RUnlock()
	for _, e := range evs {
		for _, s := range subs {
			select {
			case s.ch <- e: // blocks while the subscriber is behind
			case <-s.ctx.Done():
			}
		}
	}
}

// The Cluster methods below are documented on the Cluster interface.

// Subscribe returns a channel of the cluster's events until ctx ends.
func (c *etcdCluster[A, S]) Subscribe(ctx context.Context) <-chan Event {
	s := &subscriber{ctx: ctx, ch: make(chan Event, 64)}
	c.mu.Lock()
	c.subs[s] = struct{}{}
	c.mu.Unlock()
	go func() {
		<-ctx.Done()
		c.mu.Lock()
		delete(c.subs, s)
		c.mu.Unlock()
	}()
	return s.ch
}

func (c *etcdCluster[A, S]) Self() Member {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.st.Member(c.self)
}

func (c *etcdCluster[A, S]) Params() Params {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.st.Params
}

func (c *etcdCluster[A, S]) AppConfig() A             { c.mu.RLock(); defer c.mu.RUnlock(); return c.st.App } // fixed after Join
func (c *etcdCluster[A, S]) ServerConfig() S          { return c.srvCfg }
func (c *etcdCluster[A, S]) Quorum() int              { return c.Params().Quorum() }
func (c *etcdCluster[A, S]) Client() *clientv3.Client { return c.cli }
func (c *etcdCluster[A, S]) Namespace() string        { return c.ns }

func (c *etcdCluster[A, S]) Members() []Member {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.st.Members()
}

func (c *etcdCluster[A, S]) Sequencer() (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.st.Sequencer, c.st.Sequencer != ""
}

func (c *etcdCluster[A, S]) Consensus() (algorithm, endpoint string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.st.Algorithm, c.st.Endpoint
}

func (c *etcdCluster[A, S]) SetReady(ctx context.Context, ready bool) error {
	key := c.Params().IndexKey(PrefixReady, c.self)
	c.leaseMu.Lock()
	defer c.leaseMu.Unlock()
	c.ready = ready

	if !ready {
		_, err := c.kv.Delete(ctx, key)
		return err
	}
	_, err := c.kv.Put(ctx, key, string(c.id), clientv3.WithLease(c.lease))
	return err
}

// WaitReadyQuorum blocks until at least Quorum() nodes are ready.
func (c *etcdCluster[A, S]) WaitReadyQuorum(ctx context.Context) error {
	for {
		c.mu.RLock()
		n, need, changed := len(c.st.Ready), c.st.Params.Quorum(), c.changed
		c.mu.RUnlock()
		if n >= need {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *etcdCluster[A, S]) Leave(ctx context.Context) error {
	c.cancel()
	c.leaseMu.Lock()
	_, err := c.cli.Revoke(ctx, c.lease)
	c.leaseMu.Unlock() // liveness + ready vanish together
	if cerr := c.cli.Close(); err == nil {
		err = cerr
	}
	return err
}

// OutboundIP is the IP of the interface this host uses to reach endpoint
// (no packet is sent). Peers reach the node at this IP.
func OutboundIP(endpoint string) (string, error) {
	host := endpoint
	if u, err := url.Parse(endpoint); err == nil && u.Host != "" {
		host = u.Host
	}
	conn, err := net.Dial("udp", host)
	if err != nil {
		return "", fmt.Errorf("own IP: %w", err)
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).IP.String(), nil
}
