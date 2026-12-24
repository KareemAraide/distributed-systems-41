package cluster

// Spec is meta/schema/spec: the JSON Schema of the keys (v11). smrctl
// writes it at init; "smrctl config get meta/schema/spec" shows it.
var Spec = []byte(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "smr_library/config/etcd/schema/11",
  "title": "SMR cluster configuration in etcd",
  "description": "Property names are key paths under /<ns>/. Values are UTF-8 text, numbers in decimal; config values are JSON. Readers ignore unknown keys; smrctl writes are strict.",
  "type": "object",
  "additionalProperties": true,
  "x-strict-writes": true,
  "properties": {
    "meta/schema/version":         {"type": "string", "pattern": "^[0-9]+$", "description": "schema version of this namespace", "x-writer": "admin"},
    "meta/schema/min_reader":      {"type": "string", "pattern": "^[0-9]+$", "description": "oldest reader version that may start", "x-writer": "admin"},
    "meta/schema/spec":            {"type": "string", "contentMediaType": "application/schema+json", "description": "this document", "x-writer": "admin"},
    "meta/schema/app_spec":        {"type": "string", "contentMediaType": "application/schema+json", "description": "JSON Schema of T, $id smr_library/config/etcd/schema/11/app_spec/schema/<user-defined>", "x-writer": "admin"},
    "meta/schema/app_server_spec": {"type": "string", "contentMediaType": "application/schema+json", "description": "JSON Schema of T', $id smr_library/config/etcd/schema/11/app_server_spec/schema/<user-defined>", "x-writer": "admin"},
    "cluster/size":                {"type": "string", "pattern": "^[1-9][0-9]*$", "description": "number of nodes N; nodes are 0 … N-1", "x-writer": "admin", "x-txn": "size"},
    "cluster/size._zero_padding":  {"type": "string", "pattern": "^[1-9][0-9]*$", "description": "digits of <num> in keys; >= digits(N-1)", "default": "digits(N-1)", "x-writer": "admin", "x-txn": "size"},
    "cluster/ttl":                 {"type": "string", "pattern": "^[1-9][0-9]*$", "description": "lease TTL in seconds (liveness, ready)", "default": "2", "x-writer": "admin"},
    "smr/consensus/sequencer":     {"type": "string", "description": "host:port of the ordering service (Part III-A stand-in for consensus)", "x-writer": "sequencer"},
    "smr/consensus/algorithm":     {"type": "string", "enum": ["sequencer", "paxos"], "description": "which Replicated log implementation orders the log", "x-writer": "admin"},
    "smr/consensus/endpoint":      {"type": "string", "pattern": "^(local|member|leader|addr:.+:[0-9]{1,5}|any:.+:[0-9]{1,5}(,.+:[0-9]{1,5})*)$", "description": "how the SMR library reaches the Replicated log: local (in-process), member (any member), leader, addr:<host>:<port>, any:<h1>:<p1>,<h2>:<p2>", "x-writer": "admin"}
  },
  "patternProperties": {
    "^cluster/nodes/[0-9]+$":    {"type": "string", "pattern": "^[A-Za-z0-9_.-]+$", "description": "<id> of the server at position <num>", "x-writer": "server <id> (claim)", "x-create_only": true},
    "^cluster/liveness/[0-9]+$": {"type": "string", "format": "date-time", "description": "node start time; exists while alive", "x-writer": "node <num>", "x-lease": true},
    "^cluster/ready/[0-9]+$":    {"type": "string", "format": "date-time", "description": "time the node became ready", "x-writer": "node <num>", "x-lease": true},
    "^membership/servers/server-[A-Za-z0-9_.-]+/net\\.hostname$": {"type": "string", "description": "current IP or DNS name", "x-writer": "server <id>", "x-txn": "net"},
    "^membership/servers/server-[A-Za-z0-9_.-]+/net\\.port$":     {"type": "string", "pattern": "^[0-9]{1,5}$", "description": "cluster (gRPC) port", "x-writer": "server <id>", "x-txn": "net"},
    "^config/app/[^/]+$":                                    {"description": "one top-level field of T (JSON), checked by app_spec", "x-type": "app:T"},
    "^config/servers/(default|server-[A-Za-z0-9_.-]+)/[^/]+$": {"description": "one top-level field of T' (JSON); server-<id> overrides default; checked by app_server_spec", "x-type": "app:T'"}
  }
}
`)
