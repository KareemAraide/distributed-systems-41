// keys.go: the etcd key names of the schema, and helpers that build and
// parse them.

package cluster

import (
	"fmt"
	"strconv"
	"strings"
)

// SchemaVersion is the schema version this code reads and writes.
// v10 added smr/consensus/sequencer, v11 smr/consensus/algorithm and
// smr/consensus/endpoint (both additive: readers of v8 still start).
const (
	SchemaVersion = 11
	MinReader     = 8
)

// Shown in the assignment PDF: §VI.2, p. VI.1

// Keys and key prefixes, relative to the namespace /<ns>/.
const (
	KeyVersion       = "meta/schema/version"
	KeyMinReader     = "meta/schema/min_reader"
	KeySpec          = "meta/schema/spec"
	KeyAppSpec       = "meta/schema/app_spec"
	KeyAppServerSpec = "meta/schema/app_server_spec"

	KeySize        = "cluster/size"               // N: nodes 0 … N-1
	KeyZeroPadding = "cluster/size._zero_padding" // digits of <num> in keys
	KeyTTL         = "cluster/ttl"                // lease TTL, seconds

	PrefixSlots    = "cluster/nodes/"    // + <num> = <id>, claimed create-only
	PrefixLiveness = "cluster/liveness/" // + <num>, leased: exists iff alive
	PrefixReady    = "cluster/ready/"    // + <num>, same lease: exists iff ready

	PrefixServers  = "membership/servers/server-" // + <id> + SuffixHostname | SuffixPort
	SuffixHostname = "/net.hostname"
	SuffixPort     = "/net.port"

	PrefixAppConfig     = "config/app/"             // + <field> = JSON (type T)
	PrefixServerDefault = "config/servers/default/" // + <field> = JSON (type T')
	PrefixServerConfig  = "config/servers/server-"  // + <id> + "/" + <field> = JSON

	KeySequencer          = "smr/consensus/sequencer" // "host:port" of the ordering service
	KeyConsensusAlgorithm = "smr/consensus/algorithm" // sequencer | paxos: which Replicated log
	KeyConsensusEndpoint  = "smr/consensus/endpoint"  // how the library reaches it (pkg/rlog Connect)
)

type (
	NodeIndx int    // node position 0 … N-1: the <num> in keys
	ServerID string // server identity: the <id> in keys
)

// IndexKey builds a zero-padded key such as "cluster/ready/007".
func (p Params) IndexKey(prefix string, i NodeIndx) string {
	return fmt.Sprintf("%s%0*d", prefix, p.ZeroPadding, int(i))
}

func hostnameKey(id ServerID) string { return PrefixServers + string(id) + SuffixHostname }
func portKey(id ServerID) string     { return PrefixServers + string(id) + SuffixPort }

// parseIndex reads the <num> after prefix (padding is ignored when reading).
func parseIndex(key, prefix string) (NodeIndx, bool) {
	n, err := strconv.Atoi(strings.TrimPrefix(key, prefix))
	if err != nil || n < 0 {
		return 0, false
	}
	return NodeIndx(n), true
}

// parseServerKey splits "membership/servers/server-<id>/net.port" into id and suffix.
func parseServerKey(key string) (ServerID, string, bool) {
	rest := strings.TrimPrefix(key, PrefixServers)
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		return "", "", false
	}
	return ServerID(rest[:slash]), rest[slash:], true
}

// digits is the number of decimal digits of n (n ≥ 0).
func digits(n int) int { return len(strconv.Itoa(n)) }
