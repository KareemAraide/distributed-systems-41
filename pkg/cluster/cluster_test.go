package cluster

// Integration tests against a real etcd (v3.7.5, as in etc/cluster.sh).
// They need one of:
//
//	ETCD_TEST_ENDPOINT=http://127.0.0.1:2379   a running etcd (e.g. etc/cluster.sh up)
//	ETCD_BIN=/path/to/etcd                     started per test in a temp dir
//
// and are skipped otherwise. Each test uses its own namespace.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type appCfg struct {
	Name string `json:"name"`
}

type srvCfg struct {
	Port   int      `json:"port"`
	Tags   []string `json:"tags"`
	Limits struct {
		MaxConns int `json:"max_conns"`
		Burst    int `json:"burst"`
	} `json:"limits"`
}

func freePort(t *testing.T) int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// etcdURL returns $ETCD_TEST_ENDPOINT, or starts $ETCD_BIN, or skips.
func etcdURL(t *testing.T) string {
	if u := os.Getenv("ETCD_TEST_ENDPOINT"); u != "" {
		return u
	}
	bin := os.Getenv("ETCD_BIN")
	if bin == "" {
		t.Skip("set ETCD_TEST_ENDPOINT or ETCD_BIN to run the etcd tests")
	}
	cp, pp := freePort(t), freePort(t)
	url := fmt.Sprintf("http://127.0.0.1:%d", cp)
	peer := fmt.Sprintf("http://127.0.0.1:%d", pp)
	cmd := exec.Command(bin, "--data-dir", t.TempDir(),
		"--listen-client-urls", url, "--advertise-client-urls", url,
		"--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
		"--initial-cluster", "default="+peer, "--log-level", "error")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	for range 100 {
		if c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", cp)); err == nil {
			c.Close()
			return url
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("etcd did not start")
	return ""
}

// newNS returns a fresh namespace name for this test.
func newNS(t *testing.T) string {
	return fmt.Sprintf("test-%s-%d", strings.ReplaceAll(t.Name(), "/", "-"), time.Now().UnixNano())
}

func raw(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

func initNS(t *testing.T, url, ns string, size int, ttl time.Duration) *Admin {
	a, err := NewAdmin([]string{url}, ns)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = a.cli.Delete(ctx, "/"+ns+"/", clientv3.WithPrefix())
		a.Close()
	})
	err = a.Init(context.Background(), InitConfig{
		Params: Params{Size: size, TTL: ttl},
		App:    map[string]json.RawMessage{"name": raw("kvs")},
		ServerDefault: map[string]json.RawMessage{
			"port": raw(7000), "tags": raw([]string{"a", "b"}),
			"limits": raw(map[string]int{"max_conns": 100, "burst": 10}),
		},
		ServerOverrides: map[ServerID]map[string]json.RawMessage{
			"s1": {"tags": raw([]string{"x"}), "limits": raw(map[string]int{"burst": 99})},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// addrFor publishes 10.0.0.<i>:<port> for server s<i>, or the given port.
func addrFor(id ServerID, port int) func(srvCfg) (NetAddr, error) {
	return func(s srvCfg) (NetAddr, error) {
		if port == 0 {
			port = s.Port
		}
		return NetAddr{Hostname: "10.0.0." + string(id[1:]), Port: port}, nil
	}
}

func join(t *testing.T, url, ns string, id ServerID, port int) Cluster[appCfg, srvCfg] {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Join[appCfg, srvCfg](ctx, []string{url}, ns, id, addrFor(id, port))
	if err != nil {
		t.Fatalf("join %s: %v", id, err)
	}
	return c
}

func waitEvent(t *testing.T, ch <-chan Event, kind EventKind, idx NodeIndx, within time.Duration) Event {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case e := <-ch:
			if e.Kind == kind && e.Member.Index == idx {
				return e
			}
		case <-deadline:
			t.Fatalf("no event %v for node %d within %v", kind, idx, within)
		}
	}
}

func TestInitTwiceFails(t *testing.T) {
	url, ns := etcdURL(t), newNS(t)
	a := initNS(t, url, ns, 3, 2*time.Second)
	err := a.Init(context.Background(), InitConfig{Params: Params{Size: 3, TTL: time.Second}})
	if !errors.Is(err, ErrAlreadyInitialised) {
		t.Fatalf("got %v, want ErrAlreadyInitialised", err)
	}
}

func TestJoinReadyQuorumAndConfig(t *testing.T) {
	url, ns := etcdURL(t), newNS(t)
	initNS(t, url, ns, 3, 2*time.Second)

	// Three servers join at the same time: all get distinct slots.
	var wg sync.WaitGroup
	cs := make([]Cluster[appCfg, srvCfg], 3)
	for i := range cs {
		wg.Add(1)
		go func() { defer wg.Done(); cs[i] = join(t, url, ns, ServerID(fmt.Sprintf("s%d", i+1)), 7000+i) }()
	}
	wg.Wait()
	seen := map[NodeIndx]bool{}
	for _, c := range cs {
		idx := c.Self().Index
		if seen[idx] || idx < 0 || idx > 2 {
			t.Fatalf("bad or duplicate slot %d", idx)
		}
		seen[idx] = true
	}

	// Config: T decoded, T' = default merged with server-s1.
	if got := cs[0].AppConfig().Name; got != "kvs" {
		t.Errorf("app name %q", got)
	}
	s1 := cs[0].ServerConfig()
	if len(s1.Tags) != 1 || s1.Tags[0] != "x" || s1.Limits.MaxConns != 100 || s1.Limits.Burst != 99 {
		t.Errorf("merged server config %+v", s1)
	}
	if s2 := cs[1].ServerConfig(); len(s2.Tags) != 2 || s2.Limits.Burst != 10 {
		t.Errorf("default changed by merge: %+v", s2)
	}

	// Barrier: two of three ready is a quorum.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = cs[0].SetReady(ctx, true)
	_ = cs[1].SetReady(ctx, true)
	if err := cs[2].WaitReadyQuorum(ctx); err != nil {
		t.Fatalf("quorum: %v", err)
	}
	// Everyone sees every address.
	for _, m := range cs[2].Members() {
		if m.Addr.Port == 0 || !m.Alive {
			t.Errorf("member %+v incomplete", m)
		}
	}
	for _, c := range cs {
		_ = c.Leave(context.Background())
	}
}

func TestRecoveryKeepsSlotAndLeaveIsSeen(t *testing.T) {
	url, ns := etcdURL(t), newNS(t)
	initNS(t, url, ns, 3, 2*time.Second)
	a := join(t, url, ns, "s1", 7000)
	b := join(t, url, ns, "s2", 7001)
	events := b.Subscribe(context.Background())
	idx := a.Self().Index

	_ = a.Leave(context.Background()) // graceful: lease revoked
	waitEvent(t, events, NodeCrashed, idx, 3*time.Second)

	a2 := join(t, url, ns, "s1", 7005) // restart with a new port
	if a2.Self().Index != idx {
		t.Fatalf("recovered slot %d, want %d", a2.Self().Index, idx)
	}
	if e := waitEvent(t, events, PeerAddr, idx, 3*time.Second); e.Member.Addr.Port != 7005 {
		t.Fatalf("address event %+v", e)
	}
	_ = a2.Leave(context.Background())
	_ = b.Leave(context.Background())
}

func TestCrashDetectedByLeaseExpiry(t *testing.T) {
	url, ns := etcdURL(t), newNS(t)
	initNS(t, url, ns, 3, time.Second)
	a := join(t, url, ns, "s1", 7000)
	b := join(t, url, ns, "s2", 7001)
	events := b.Subscribe(context.Background())
	idx := a.Self().Index

	// Simulate a crash: close the connection without revoking the lease.
	a.(*etcdCluster[appCfg, srvCfg]).cancel()
	a.(*etcdCluster[appCfg, srvCfg]).cli.Close()
	start := time.Now()
	waitEvent(t, events, NodeCrashed, idx, 5*time.Second)
	t.Logf("crash detected after %v (ttl 1s)", time.Since(start).Round(100*time.Millisecond))
	_ = b.Leave(context.Background())
}

func TestNoSlotWhenFull(t *testing.T) {
	url, ns := etcdURL(t), newNS(t)
	initNS(t, url, ns, 1, 2*time.Second)
	a := join(t, url, ns, "s1", 7000)
	defer a.Leave(context.Background())
	_, err := Join[appCfg, srvCfg](context.Background(), []string{url}, ns, "s2", addrFor("s2", 7001))
	if !errors.Is(err, ErrNoSlot) {
		t.Fatalf("got %v, want ErrNoSlot", err)
	}
}

func TestSchemaTooNew(t *testing.T) {
	url, ns := etcdURL(t), newNS(t)
	a := initNS(t, url, ns, 3, 2*time.Second)
	_, _ = a.kv.Put(context.Background(), KeyMinReader, "99")
	_, err := Join[appCfg, srvCfg](context.Background(), []string{url}, ns, "s1", addrFor("s1", 7000))
	if !errors.Is(err, ErrSchemaTooNew) {
		t.Fatalf("got %v, want ErrSchemaTooNew", err)
	}
}

func TestSetSizeChecksPadding(t *testing.T) {
	url, ns := etcdURL(t), newNS(t)
	a := initNS(t, url, ns, 3, 2*time.Second) // padding = digits(2) = 1
	ctx := context.Background()
	if err := a.SetSize(ctx, 10); err != nil { // digits(9) = 1: fine
		t.Fatal(err)
	}
	if err := a.SetSize(ctx, 11); !errors.Is(err, ErrPadding) { // digits(10) = 2 > 1
		t.Fatalf("got %v, want ErrPadding", err)
	}
}

func TestClaimSlotScanFallback(t *testing.T) {
	url, ns := etcdURL(t), newNS(t)
	a := initNS(t, url, ns, 4, 2*time.Second)
	ctx := context.Background()
	st, err := load[appCfg, srvCfg](ctx, a.kv)
	if err != nil {
		t.Fatal(err)
	}
	// Slots 0–2 taken; a "random" source that always says 0 forces the scan.
	for i := range 3 {
		_, _ = a.kv.Put(ctx, st.Params.IndexKey(PrefixSlots, NodeIndx(i)), fmt.Sprintf("x%d", i))
	}
	idx, err := claimSlot(ctx, a.kv, st, "s9", func(int) int { return 0 })
	if err != nil || idx != 3 {
		t.Fatalf("got %d, %v; want 3", idx, err)
	}
}

func TestSequencerAddress(t *testing.T) {
	url, ns := etcdURL(t), newNS(t)
	a := initNS(t, url, ns, 3, 2*time.Second)
	b := join(t, url, ns, "s1", 7000)
	defer b.Leave(context.Background())
	if _, ok := b.Sequencer(); ok {
		t.Fatal("sequencer address before it was published")
	}
	if err := a.SetSequencer(context.Background(), "10.0.0.9:50050"); err != nil {
		t.Fatal(err)
	}
	for range 50 {
		if s, ok := b.Sequencer(); ok && s == "10.0.0.9:50050" {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("sequencer address not seen by the watch")
}
