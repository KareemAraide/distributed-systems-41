// Command smrctl administers the cluster configuration in etcd.
//
// PART III-A — given.
//
//	smrctl [-etcd URL] [-ns smr] config init -size N [-ttl S] [-padding P]
//	        [-app FILE] [-app-spec FILE] [-server-default FILE] [-app-server-spec FILE]
//	        [-server ID=FILE]...
//	smrctl config get [PREFIX]        every key under /<ns>/PREFIX
//	smrctl config set size N          compare-and-swap on size and padding
//	smrctl status                     the nodes: slot, id, address, alive, ready
//	smrctl consensus set ALG ENDPOINT select the Replicated log (smr/consensus/):
//	                                  ALG sequencer|paxos, ENDPOINT local|member|leader|
//	                                  addr:HOST:PORT|any:H1:P1,H2:P2
//
// init writes everything in one create-only transaction (it fails if the
// namespace is already initialised) after checking every config against its
// JSON Schema: the files of -app / -server-default / -server against
// -app-spec / -app-server-spec, and all keys against meta/schema/spec.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/KareemAraide/distributed-systems-41/pkg/cluster"
)

func main() {
	etcd := flag.String("etcd", envOr("ETCD_ENDPOINTS", "http://127.0.0.1:2379"), "etcd endpoints, comma-separated")
	ns := flag.String("ns", envOr("ETCD_NAMESPACE", "smr"), "namespace: keys live under /<ns>/")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: smrctl [-etcd URL] [-ns NS] config init|get|set ... | status | consensus set ALG ENDPOINT")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}
	a, err := cluster.NewAdmin(strings.Split(*etcd, ","), *ns)
	if err != nil {
		die(err)
	}
	defer a.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	switch {
	case len(args) >= 2 && args[0] == "config" && args[1] == "init":
		err = initCmd(ctx, a, args[2:])
	case len(args) >= 2 && args[0] == "config" && args[1] == "get":
		err = getCmd(ctx, a, args[2:])
	case len(args) == 4 && args[0] == "config" && args[1] == "set" && args[2] == "size":
		var n int
		if n, err = strconv.Atoi(args[3]); err == nil {
			err = a.SetSize(ctx, n)
		}
	case len(args) == 4 && args[0] == "consensus" && args[1] == "set":
		err = consensusCmd(ctx, a, args[2], args[3])
	case args[0] == "status":
		err = statusCmd(ctx, a)
	default:
		flag.Usage()
		os.Exit(2)
	}
	if err != nil {
		die(err)
	}
}

type serverFiles map[cluster.ServerID]string

func (s serverFiles) String() string { return fmt.Sprint(map[cluster.ServerID]string(s)) }
func (s serverFiles) Set(v string) error {
	id, file, ok := strings.Cut(v, "=")
	if !ok {
		return errors.New("want ID=FILE")
	}
	s[cluster.ServerID(id)] = file
	return nil
}

// initCmd is "config init": writes the schema, the size, the TTL and the
// configurations of a new namespace (refused if it exists).
func initCmd(ctx context.Context, a *cluster.Admin, args []string) error {
	fs := flag.NewFlagSet("config init", flag.ExitOnError)
	size := fs.Int("size", 0, "number of nodes N (required)")
	ttl := fs.Int("ttl", 2, "lease TTL in seconds (crash detection takes about 2×ttl)")
	padding := fs.Int("padding", 0, "digits of <num> in keys (default digits(N-1))")
	appFile := fs.String("app", "", "JSON object: the app's configuration T")
	appSpec := fs.String("app-spec", "", "JSON Schema of T")
	defFile := fs.String("server-default", "", "JSON object: T' for every server")
	srvSpec := fs.String("app-server-spec", "", "JSON Schema of T'")
	overrides := serverFiles{}
	fs.Var(overrides, "server", "ID=FILE: partial T' for server ID (repeatable)")
	fs.Parse(args)
	if *size < 1 {
		return errors.New("config init: -size N is required")
	}

	cfg := cluster.InitConfig{
		Params:          cluster.Params{Size: *size, ZeroPadding: *padding, TTL: time.Duration(*ttl) * time.Second},
		ServerOverrides: map[cluster.ServerID]map[string]json.RawMessage{},
	}
	var err error
	if cfg.AppSpec, err = readOpt(*appSpec); err != nil {
		return err
	}
	if cfg.AppServerSpec, err = readOpt(*srvSpec); err != nil {
		return err
	}
	if cfg.App, err = readObject(*appFile); err != nil {
		return err
	}
	if cfg.ServerDefault, err = readObject(*defFile); err != nil {
		return err
	}
	for id, f := range overrides {
		if cfg.ServerOverrides[id], err = readObject(f); err != nil {
			return err
		}
	}

	// Validate before writing: T, T' (default, and default+override per server), then all keys.
	if err := validate("app", cfg.AppSpec, cfg.App); err != nil {
		return err
	}
	if err := validate("server-default", cfg.AppServerSpec, cfg.ServerDefault); err != nil {
		return err
	}
	for id, o := range cfg.ServerOverrides {
		merged := map[string]json.RawMessage{}
		for k, v := range cfg.ServerDefault {
			merged[k] = v
		}
		for k, v := range o {
			merged[k] = v
		}
		if err := validate("server "+string(id), cfg.AppServerSpec, merged); err != nil {
			return err
		}
	}
	if err := validateKeys(cfg); err != nil {
		return err
	}
	if err := a.Init(ctx, cfg); err != nil {
		return err
	}
	fmt.Printf("initialised: size %d, ttl %ds, schema v%d\n", *size, *ttl, cluster.SchemaVersion)
	return nil
}

// validate checks a config object against a JSON Schema (no schema: accept).
func validate(what string, schema json.RawMessage, obj map[string]json.RawMessage) error {
	if len(schema) == 0 {
		return nil
	}
	raw := []byte(`{}`)
	if obj != nil {
		raw, _ = json.Marshal(obj)
	}
	if err := check(schema, raw); err != nil {
		return fmt.Errorf("%s config: %w", what, err)
	}
	return nil
}

// validateKeys checks the keys init will write against meta/schema/spec.
func validateKeys(cfg cluster.InitConfig) error {
	p := cfg.Params
	pad := p.ZeroPadding
	if pad == 0 {
		pad = len(strconv.Itoa(p.Size - 1))
	}
	keys := map[string]string{
		cluster.KeySize:        strconv.Itoa(p.Size),
		cluster.KeyZeroPadding: strconv.Itoa(pad),
		cluster.KeyTTL:         strconv.Itoa(int(p.TTL / time.Second)),
	}
	add := func(prefix string, fields map[string]json.RawMessage) {
		for f, v := range fields {
			keys[prefix+f] = string(v)
		}
	}
	add(cluster.PrefixAppConfig, cfg.App)
	add(cluster.PrefixServerDefault, cfg.ServerDefault)
	for id, o := range cfg.ServerOverrides {
		add(cluster.PrefixServerConfig+string(id)+"/", o)
	}
	raw, _ := json.Marshal(keys)
	if err := check(cluster.Spec, raw); err != nil {
		return fmt.Errorf("keys: %w", err)
	}
	return nil
}

// check validates the JSON document doc against the JSON Schema schema.
func check(schema, doc []byte) error {
	s, err := jsonschema.UnmarshalJSON(bytes.NewReader(schema))
	if err != nil {
		return fmt.Errorf("schema: %w", err)
	}
	v, err := jsonschema.UnmarshalJSON(bytes.NewReader(doc))
	if err != nil {
		return err
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource("file:///schema.json", s); err != nil {
		return err
	}
	sch, err := c.Compile("file:///schema.json")
	if err != nil {
		return fmt.Errorf("schema: %w", err)
	}
	return sch.Validate(v)
}

// getCmd is "config get [prefix]": prints every key under prefix.
func getCmd(ctx context.Context, a *cluster.Admin, args []string) error {
	prefix := ""
	if len(args) > 0 {
		prefix = args[0]
	}
	kvs, err := a.Dump(ctx, prefix)
	if err != nil {
		return err
	}
	for _, kv := range kvs {
		v := kv.Value
		if strings.HasPrefix(kv.Key, "meta/schema/") && strings.HasSuffix(kv.Key, "spec") && kv.Key != prefix {
			v = fmt.Sprintf("<JSON Schema, %d bytes>", len(v)) // full text: config get <key>
		}
		fmt.Printf("%s = %s\n", kv.Key, v)
	}
	return nil
}

// consensusCmd checks ALG and ENDPOINT against meta/schema/spec, then writes them.
func consensusCmd(ctx context.Context, a *cluster.Admin, alg, endpoint string) error {
	raw, _ := json.Marshal(map[string]string{cluster.KeyConsensusAlgorithm: alg, cluster.KeyConsensusEndpoint: endpoint})
	if err := check(cluster.Spec, raw); err != nil {
		return fmt.Errorf("consensus: %w", err)
	}
	return a.SetConsensus(ctx, alg, endpoint)
}

// statusCmd is "status": prints the parameters and every slot's member.
func statusCmd(ctx context.Context, a *cluster.Admin) error {
	st, err := a.State(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("size %d, quorum %d, ttl %v, schema v%d, consensus %s %s, sequencer %s\n",
		st.Params.Size, st.Params.Quorum(), st.Params.TTL, st.Schema.Version,
		orDash(st.Algorithm), orDash(st.Endpoint), orDash(st.Sequencer))
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "NUM\tID\tADDR\tALIVE\tREADY")
	for i := cluster.NodeIndx(0); int(i) < st.Params.Size; i++ {
		m := st.Member(i)
		addr := "-"
		if m.Addr.Hostname != "" {
			addr = m.Addr.String()
		}
		fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\n", i, orDash(string(m.ID)), addr, yes(m.Alive), yes(m.Ready))
	}
	return w.Flush()
}

// readOpt returns the contents of file, or nil when no file is named.
func readOpt(file string) (json.RawMessage, error) {
	if file == "" {
		return nil, nil
	}
	return os.ReadFile(file)
}

// readObject reads file as a JSON object, one raw value per field (nil
// when no file is named).
func readObject(file string) (map[string]json.RawMessage, error) {
	if file == "" {
		return nil, nil
	}
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("%s: want a JSON object: %w", file, err)
	}
	return m, nil
}

// envOr returns the environment variable k, or def when it is unset.
func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// orDash prints an empty string as "-".
func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// yes prints a bool as yes/no.
func yes(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

// die prints err and exits with status 1.
func die(err error) {
	fmt.Fprintln(os.Stderr, "smrctl:", err)
	os.Exit(1)
}
