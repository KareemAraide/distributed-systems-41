// state.go: ClusterState, the typed copy of the namespace, and how etcd keys
// are read into it.

package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

// Schema mirrors meta/schema/.
type Schema struct {
	Version       int             `etcd:"meta/schema/version"`
	MinReader     int             `etcd:"meta/schema/min_reader"`
	Spec          json.RawMessage `etcd:"meta/schema/spec"`
	AppSpec       json.RawMessage `etcd:"meta/schema/app_spec"`
	AppServerSpec json.RawMessage `etcd:"meta/schema/app_server_spec"`
}

// CanRead reports whether code built for SchemaVersion may start.
func (s Schema) CanRead() bool { return s.MinReader <= SchemaVersion }

// Shown in the assignment PDF: §VI.2, p. VI.2

// Params mirrors the admin-written cluster/ keys.
type Params struct {
	Size        int           `etcd:"cluster/size"`
	ZeroPadding int           `etcd:"cluster/size._zero_padding"`
	TTL         time.Duration `etcd:"cluster/ttl" unit:"s"`
}

// Quorum is the number of ready nodes the startup barrier waits for.
func (p Params) Quorum() int { return p.Size/2 + 1 }

// NetAddr is where peers reach a server: membership/servers/server-<id>/net.*,
// both keys written in one transaction.
type NetAddr struct {
	Hostname string `etcd:"net.hostname"`
	Port     int    `etcd:"net.port"`
}

// Member is one node as this process currently sees it.
type Member struct {
	Index NodeIndx
	ID    ServerID
	Addr  NetAddr
	Alive bool // cluster/liveness/<num> exists
	Ready bool // cluster/ready/<num> exists
}

func (a NetAddr) String() string { return net.JoinHostPort(a.Hostname, strconv.Itoa(a.Port)) }

// ClusterState is the typed copy of the namespace at revision Rev.
// A is the app config type T, S the per-server config type T'.
type ClusterState[A, S any] struct {
	Rev    int64
	Schema Schema
	Params Params

	Slots     map[NodeIndx]ServerID // cluster/nodes/<num>
	Addrs     map[ServerID]NetAddr  // membership/servers/server-<id>/net.*
	Alive     map[NodeIndx]bool     // cluster/liveness/<num>
	Ready     map[NodeIndx]bool     // cluster/ready/<num>
	Sequencer string                // smr/consensus/sequencer
	Algorithm string                // smr/consensus/algorithm
	Endpoint  string                // smr/consensus/endpoint

	App             A                            // config/app/
	ServerDefault   S                            // config/servers/default/
	ServerOverrides map[ServerID]json.RawMessage // config/servers/server-<id>/ (partial)
}

// decodeState builds a ClusterState from all keys of the namespace read at rev.
func decodeState[A, S any](kvs []*mvccpb.KeyValue, rev int64) (*ClusterState[A, S], error) {
	st := &ClusterState[A, S]{
		Rev:             rev,
		Slots:           map[NodeIndx]ServerID{},
		Addrs:           map[ServerID]NetAddr{},
		Alive:           map[NodeIndx]bool{},
		Ready:           map[NodeIndx]bool{},
		ServerOverrides: map[ServerID]json.RawMessage{},
	}
	var (
		seen      = map[string]bool{}
		app       = map[string]json.RawMessage{}
		def       = map[string]json.RawMessage{}
		overrides = map[ServerID]map[string]json.RawMessage{}
	)
	for _, kv := range kvs {
		k, v := string(kv.Key), kv.Value
		seen[k] = true
		var err error
		switch {
		case k == KeyVersion:
			st.Schema.Version, err = strconv.Atoi(string(v))
		case k == KeyMinReader:
			st.Schema.MinReader, err = strconv.Atoi(string(v))
		case k == KeySpec:
			st.Schema.Spec = json.RawMessage(v)
		case k == KeyAppSpec:
			st.Schema.AppSpec = json.RawMessage(v)
		case k == KeyAppServerSpec:
			st.Schema.AppServerSpec = json.RawMessage(v)
		case k == KeySize:
			st.Params.Size, err = strconv.Atoi(string(v))
		case k == KeyZeroPadding:
			st.Params.ZeroPadding, err = strconv.Atoi(string(v))
		case k == KeyTTL:
			var sec int
			sec, err = strconv.Atoi(string(v))
			st.Params.TTL = time.Duration(sec) * time.Second
		case strings.HasPrefix(k, PrefixAppConfig):
			app[strings.TrimPrefix(k, PrefixAppConfig)] = json.RawMessage(v)
		case strings.HasPrefix(k, PrefixServerDefault):
			def[strings.TrimPrefix(k, PrefixServerDefault)] = json.RawMessage(v)
		case strings.HasPrefix(k, PrefixServerConfig):
			id, field, ok := strings.Cut(strings.TrimPrefix(k, PrefixServerConfig), "/")
			if !ok {
				continue
			}
			if overrides[ServerID(id)] == nil {
				overrides[ServerID(id)] = map[string]json.RawMessage{}
			}
			overrides[ServerID(id)][field] = json.RawMessage(v)
		default:
			st.applyKey(k, v, false) // cluster/, membership/ and smr/ keys
		}
		if err != nil {
			return nil, fmt.Errorf("key %s: %w", k, err)
		}
	}
	for _, k := range []string{KeyVersion, KeyMinReader, KeySize, KeyTTL} {
		if !seen[k] {
			return nil, fmt.Errorf("%w: missing key %s", ErrNotInitialised, k)
		}
	}
	if st.Params.Size < 1 {
		return nil, errors.New("cluster/size must be ≥ 1")
	}
	if !seen[KeyZeroPadding] { // spec default: digits(N-1)
		st.Params.ZeroPadding = digits(st.Params.Size - 1)
	}
	// Generic configs: each key below the prefix is one top-level JSON field.
	if err := decodeFields(app, &st.App); err != nil {
		return nil, fmt.Errorf("config/app: %w", err)
	}
	if err := decodeFields(def, &st.ServerDefault); err != nil {
		return nil, fmt.Errorf("config/servers/default: %w", err)
	}
	for id, fields := range overrides {
		raw, err := json.Marshal(fields)
		if err != nil {
			return nil, err
		}
		st.ServerOverrides[id] = raw
	}
	return st, nil
}

// decodeFields assembles {field: value, …} and unmarshals it into out.
func decodeFields(fields map[string]json.RawMessage, out any) error {
	if len(fields) == 0 {
		return nil
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

// applyKey updates the runtime part of the state (cluster/, membership/, smr/)
// for one put or delete. It returns the kind and node of the change, or
// ok=false for keys that produce no event.
func (st *ClusterState[A, S]) applyKey(k string, v []byte, del bool) (EventKind, NodeIndx, ServerID, bool) {
	switch {
	case k == KeyConsensusAlgorithm:
		st.Algorithm = string(v)
		if del {
			st.Algorithm = ""
		}
		return 0, 0, "", false

	case k == KeyConsensusEndpoint:
		st.Endpoint = string(v)
		if del {
			st.Endpoint = ""
		}
		return 0, 0, "", false

	case k == KeySequencer:
		if del {
			st.Sequencer = ""
		} else {
			st.Sequencer = string(v)
		}
		return 0, 0, "", false

	case strings.HasPrefix(k, PrefixSlots):
		i, ok := parseIndex(k, PrefixSlots)
		if !ok {
			return 0, 0, "", false
		}
		if del {
			id := st.Slots[i]
			delete(st.Slots, i)
			return SlotFreed, i, id, true
		}
		st.Slots[i] = ServerID(v)
		return SlotClaimed, i, ServerID(v), true

	case strings.HasPrefix(k, PrefixLiveness):
		i, ok := parseIndex(k, PrefixLiveness)
		if !ok {
			return 0, 0, "", false
		}
		if del {
			delete(st.Alive, i)
			delete(st.Ready, i) // a dead node is never ready
			return NodeCrashed, i, st.Slots[i], true
		}
		st.Alive[i] = true
		return NodeAlive, i, st.Slots[i], true

	case strings.HasPrefix(k, PrefixReady):
		i, ok := parseIndex(k, PrefixReady)
		if !ok {
			return 0, 0, "", false
		}
		if del {
			delete(st.Ready, i)
			return NodeNotReady, i, st.Slots[i], true
		}
		st.Ready[i] = true
		return NodeReady, i, st.Slots[i], true

	case strings.HasPrefix(k, PrefixServers):
		id, suffix, ok := parseServerKey(k)
		if !ok || del {
			return 0, 0, "", false
		}
		a := st.Addrs[id]
		switch suffix {
		case SuffixHostname:
			a.Hostname = string(v)
		case SuffixPort:
			p, err := strconv.Atoi(string(v))
			if err != nil {
				return 0, 0, "", false
			}
			a.Port = p
		default:
			return 0, 0, "", false
		}
		st.Addrs[id] = a
		i, _ := st.IndexOf(id)
		return PeerAddr, i, id, true
	}
	return 0, 0, "", false
}

// IndexOf finds the slot of a server, or false (used for recovery).
func (st *ClusterState[A, S]) IndexOf(id ServerID) (NodeIndx, bool) {
	for i, v := range st.Slots {
		if v == id {
			return i, true
		}
	}
	return -1, false
}

// Member returns node i as currently known.
func (st *ClusterState[A, S]) Member(i NodeIndx) Member {
	id := st.Slots[i]
	return Member{Index: i, ID: id, Addr: st.Addrs[id], Alive: st.Alive[i], Ready: st.Ready[i]}
}

// Members returns all claimed slots in index order.
func (st *ClusterState[A, S]) Members() []Member {
	out := make([]Member, 0, len(st.Slots))
	for i := range st.Slots {
		out = append(out, st.Member(i))
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Index < out[b].Index })
	return out
}

// ServerConfig returns the default merged with server-<id>, field by field.
func (st *ClusterState[A, S]) ServerConfig(id ServerID) (S, error) {
	// Deep copy via JSON: a plain struct copy shares slices and maps with the
	// default, and Unmarshal would then write into the default's backing arrays.
	var cfg S
	b, err := json.Marshal(st.ServerDefault)
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		return cfg, err
	}
	if o, ok := st.ServerOverrides[id]; ok {
		// Only fields present in the override change; nested structs merge, slices are replaced.
		if err := json.Unmarshal(o, &cfg); err != nil {
			return cfg, fmt.Errorf("server-%s config: %w", id, err)
		}
	}
	return cfg, nil
}
