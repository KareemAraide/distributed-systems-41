package cluster

// Admin side (cmd/smrctl, cmd/sequencer): initialise a namespace, change
// the size, read the state, publish the sequencer's address.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/namespace"
)

var (
	ErrAlreadyInitialised = errors.New("cluster: namespace already initialised")
	ErrPadding            = errors.New("cluster: size._zero_padding < digits(size-1)")
	ErrConflict           = errors.New("cluster: changed concurrently, retry")
)

// InitConfig is everything `smrctl config init` writes.
// App, ServerDefault and each override are JSON objects, one field per key.
type InitConfig struct {
	Params          Params
	AppSpec         json.RawMessage // JSON Schema of T
	AppServerSpec   json.RawMessage // JSON Schema of T'
	App             map[string]json.RawMessage
	ServerDefault   map[string]json.RawMessage
	ServerOverrides map[ServerID]map[string]json.RawMessage // partial T' per server
}

// Admin is a namespaced etcd client for smrctl and the sequencer.
type Admin struct {
	cli *clientv3.Client
	kv  clientv3.KV
}

// NewAdmin connects to etcd at endpoints, for namespace ns.
func NewAdmin(endpoints []string, ns string) (*Admin, error) {
	cli, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	return &Admin{cli: cli, kv: namespace.NewKV(cli.KV, "/"+ns+"/")}, nil
}

func (a *Admin) Close() error { return a.cli.Close() }

// Init writes the whole configuration in one create-only transaction.
// JSON Schema validation of the configs happens in smrctl, before this call.
func (a *Admin) Init(ctx context.Context, cfg InitConfig) error {
	p := cfg.Params
	if p.Size < 1 || p.TTL < time.Second {
		return errors.New("cluster: size ≥ 1 and ttl ≥ 1s required")
	}
	if p.ZeroPadding == 0 {
		p.ZeroPadding = digits(p.Size - 1)
	}
	if p.ZeroPadding < digits(p.Size-1) {
		return ErrPadding
	}
	ops := []clientv3.Op{
		clientv3.OpPut(KeyVersion, strconv.Itoa(SchemaVersion)),
		clientv3.OpPut(KeyMinReader, strconv.Itoa(MinReader)),
		clientv3.OpPut(KeySpec, string(Spec)),
		clientv3.OpPut(KeyAppSpec, string(orEmpty(cfg.AppSpec))),
		clientv3.OpPut(KeyAppServerSpec, string(orEmpty(cfg.AppServerSpec))),
		clientv3.OpPut(KeySize, strconv.Itoa(p.Size)),
		clientv3.OpPut(KeyZeroPadding, strconv.Itoa(p.ZeroPadding)),
		clientv3.OpPut(KeyTTL, strconv.Itoa(int(p.TTL/time.Second))),
	}
	add := func(prefix string, fields map[string]json.RawMessage) {
		for f, raw := range fields {
			ops = append(ops, clientv3.OpPut(prefix+f, string(raw)))
		}
	}
	add(PrefixAppConfig, cfg.App)
	add(PrefixServerDefault, cfg.ServerDefault)
	for id, o := range cfg.ServerOverrides {
		add(PrefixServerConfig+string(id)+"/", o)
	}
	resp, err := a.kv.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(KeyVersion), "=", 0)). // namespace empty
		Then(ops...).
		Commit()
	if err != nil {
		return err
	}
	if !resp.Succeeded {
		return ErrAlreadyInitialised
	}
	return nil
}

// orEmpty returns b, or {} when b is empty.
func orEmpty(b json.RawMessage) json.RawMessage {
	if len(b) == 0 {
		return json.RawMessage(`{}`)
	}
	return b
}

// SetSize changes cluster/size, compare-and-swap on size and padding:
// it fails with ErrConflict if either changed since it was read.
func (a *Admin) SetSize(ctx context.Context, n int) error {
	resp, err := a.kv.Txn(ctx).Then(clientv3.OpGet(KeySize), clientv3.OpGet(KeyZeroPadding)).Commit()
	if err != nil {
		return err
	}
	sizeKV := resp.Responses[0].GetResponseRange().Kvs
	padKV := resp.Responses[1].GetResponseRange().Kvs
	if len(sizeKV) == 0 {
		return ErrNotInitialised
	}
	pad, padRev := digits(n-1), int64(0) // the padding key is optional (spec default)
	if len(padKV) > 0 {
		if pad, err = strconv.Atoi(string(padKV[0].Value)); err != nil {
			return err
		}
		padRev = padKV[0].ModRevision
	}
	if n < 1 || pad < digits(n-1) {
		return ErrPadding
	}
	cmp := []clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(KeySize), "=", sizeKV[0].ModRevision)}
	if padRev != 0 {
		cmp = append(cmp, clientv3.Compare(clientv3.ModRevision(KeyZeroPadding), "=", padRev))
	} else {
		cmp = append(cmp, clientv3.Compare(clientv3.CreateRevision(KeyZeroPadding), "=", 0))
	}
	t, err := a.kv.Txn(ctx).If(cmp...).Then(clientv3.OpPut(KeySize, strconv.Itoa(n))).Commit()
	if err != nil {
		return err
	}
	if !t.Succeeded {
		return ErrConflict
	}
	return nil
}

// KV is one key and its value, as stored.
type KV struct{ Key, Value string }

// Dump returns every key of the namespace (prefix "" = all), sorted.
func (a *Admin) Dump(ctx context.Context, prefix string) ([]KV, error) {
	resp, err := a.kv.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	out := make([]KV, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		out = append(out, KV{string(kv.Key), string(kv.Value)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

// State reads the namespace with untyped configs (for smrctl status).
func (a *Admin) State(ctx context.Context) (*ClusterState[map[string]any, map[string]any], error) {
	return load[map[string]any, map[string]any](ctx, a.kv)
}

// SetSequencer publishes the ordering service's address (smr/consensus/sequencer).
func (a *Admin) SetSequencer(ctx context.Context, addr string) error {
	_, err := a.kv.Put(ctx, KeySequencer, addr)
	if err != nil {
		return fmt.Errorf("publish %s: %w", KeySequencer, err)
	}
	return nil
}

// SetConsensus selects the Replicated log: smr/consensus/algorithm and
// smr/consensus/endpoint, written together.
func (a *Admin) SetConsensus(ctx context.Context, algorithm, endpoint string) error {
	_, err := a.kv.Txn(ctx).Then(
		clientv3.OpPut(KeyConsensusAlgorithm, algorithm),
		clientv3.OpPut(KeyConsensusEndpoint, endpoint)).Commit()
	if err != nil {
		return fmt.Errorf("set smr/consensus/: %w", err)
	}
	return nil
}

// WaitInitialised waits (up to limit) until smrctl config init has run.
func (a *Admin) WaitInitialised(ctx context.Context, limit time.Duration) error {
	_, err := loadWait[map[string]any, map[string]any](ctx, a.kv, limit)
	return err
}
