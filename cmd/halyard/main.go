// Command halyard runs a halyard node and talks to a cluster.
//
//	halyard server --id 1 --listen 127.0.0.1:7001 --peers 1=127.0.0.1:7001,2=...,3=... --data ./data/n1
//	halyard put <key> <value>
//	halyard get <key>
//	halyard del <key>
//	halyard cas [--absent] <key> <expected> <new>
//	halyard scan [--limit n] [start [end]]
//	halyard split <key>
//	halyard move <key> <from-node> <to-node>
//	halyard status
//	halyard bench [--clients n] [--duration d] [--reads f]
//
// Client commands find the cluster through --addrs or HALYARD_ADDRS.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/integral0909/halyard/client"
	"github.com/integral0909/halyard/node"
	"github.com/integral0909/halyard/transport"
	"github.com/integral0909/halyard/wal"
)

const usage = `halyard is a sharded, replicated key-value store.

Usage:
  halyard server  --id N --listen ADDR --peers ID=ADDR,... --data DIR [--bootstrap IDS]
  halyard get     KEY
  halyard put     KEY VALUE
  halyard del     KEY
  halyard cas     [--absent] KEY EXPECTED NEW
  halyard scan    [--limit N] [START [END]]
  halyard split   KEY
  halyard move    KEY FROM-NODE TO-NODE
  halyard status
  halyard bench   [--clients N] [--duration D] [--reads F] [--keys N] [--value-size N]

Client commands take --addrs host:port,... (default $HALYARD_ADDRS or
127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003) and --timeout.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "server":
		err = runServer(args)
	case "get", "put", "del", "cas", "scan", "split", "move", "status":
		err = runClient(cmd, args)
	case "bench":
		err = runBench(args)
	case "help", "-h", "--help":
		fmt.Print(usage)
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func parsePeers(s string) (map[uint64]string, error) {
	peers := map[uint64]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("bad peer %q, want ID=ADDR", part)
		}
		n, err := strconv.ParseUint(id, 10, 64)
		if err != nil || n == 0 {
			return nil, fmt.Errorf("bad peer id %q", id)
		}
		peers[n] = addr
	}
	return peers, nil
}

func parseIDs(s string) ([]uint64, error) {
	var ids []uint64
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.ParseUint(part, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("bad node id %q", part)
		}
		ids = append(ids, n)
	}
	return ids, nil
}

func runServer(args []string) error {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	id := fs.Uint64("id", 0, "node id (required)")
	listen := fs.String("listen", "", "listen address (default: this node's address in --peers)")
	peersFlag := fs.String("peers", "", "all nodes as ID=ADDR,... (required)")
	data := fs.String("data", "", "data directory (required)")
	bootstrap := fs.String("bootstrap", "", "IDs of the nodes that form a new cluster (default: all peers)")
	tick := fs.Duration("tick", 10*time.Millisecond, "Raft tick length")
	election := fs.Int("election-ticks", 30, "election timeout in ticks")
	heartbeat := fs.Int("heartbeat-ticks", 3, "heartbeat interval in ticks")
	noSync := fs.Bool("unsafe-no-fsync", false, "never fsync the log (benchmarks only; loses data on power loss)")
	snapEntries := fs.Uint64("snapshot-entries", 10000, "applied entries between snapshots")
	verbose := fs.Bool("v", false, "log diagnostics")
	_ = fs.Parse(args)
	if *id == 0 || *peersFlag == "" || *data == "" {
		return errors.New("server needs --id, --peers and --data")
	}
	peers, err := parsePeers(*peersFlag)
	if err != nil {
		return err
	}
	if _, ok := peers[*id]; !ok {
		return fmt.Errorf("node %d is not in --peers", *id)
	}
	addr := *listen
	if addr == "" {
		addr = peers[*id]
	}
	var boot []uint64
	if *bootstrap != "" {
		if boot, err = parseIDs(*bootstrap); err != nil {
			return err
		}
	} else {
		for pid := range peers {
			boot = append(boot, pid)
		}
		sort.Slice(boot, func(i, j int) bool { return boot[i] < boot[j] })
	}
	logger := log.New(os.Stderr, fmt.Sprintf("[node %d] ", *id), log.LstdFlags|log.Lmicroseconds)
	cfg := node.Config{
		ID: *id, DataDir: *data, Peers: peers, Bootstrap: boot,
		ElectionTicks: *election, HeartbeatTicks: *heartbeat,
		SnapshotEntries: *snapEntries,
		Seed:            time.Now().UnixNano(),
	}
	if *noSync {
		cfg.WAL.Sync = wal.SyncNever
	}
	if *verbose {
		cfg.Logf = logger.Printf
	} else {
		cfg.Logf = func(string, ...any) {}
	}
	srv, err := transport.Start(transport.Config{Node: cfg, Listen: addr, Tick: *tick, Logger: logger})
	if err != nil {
		return err
	}
	logger.Printf("listening on %s, data in %s", srv.Addr(), *data)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	logger.Printf("shutting down")
	srv.Close()
	return nil
}

func defaultAddrs() string {
	if a := os.Getenv("HALYARD_ADDRS"); a != "" {
		return a
	}
	return "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"
}

func splitAddrs(s string) []string {
	var out []string
	for _, a := range strings.Split(s, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return out
}

func runClient(cmd string, args []string) error {
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	addrs := fs.String("addrs", defaultAddrs(), "node addresses")
	timeout := fs.Duration("timeout", 10*time.Second, "operation timeout")
	limit := fs.Int("limit", 0, "scan: maximum number of keys (0 = no limit)")
	absent := fs.Bool("absent", false, "cas: succeed only if the key does not exist")
	_ = fs.Parse(args)
	rest := fs.Args()
	cl, err := client.New(client.Config{Addrs: splitAddrs(*addrs), Timeout: *timeout})
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx := context.Background()
	need := func(n int, what string) error {
		if len(rest) != n {
			return fmt.Errorf("usage: halyard %s %s", cmd, what)
		}
		return nil
	}
	switch cmd {
	case "get":
		if err := need(1, "KEY"); err != nil {
			return err
		}
		v, ver, found, err := cl.Get(ctx, []byte(rest[0]))
		if err != nil {
			return err
		}
		if !found {
			fmt.Println("(not found)")
			os.Exit(3)
		}
		fmt.Printf("%s\t(version %d)\n", v, ver)
	case "put":
		if err := need(2, "KEY VALUE"); err != nil {
			return err
		}
		ver, err := cl.Put(ctx, []byte(rest[0]), []byte(rest[1]))
		if err != nil {
			return err
		}
		fmt.Printf("ok (version %d)\n", ver)
	case "del":
		if err := need(1, "KEY"); err != nil {
			return err
		}
		existed, err := cl.Delete(ctx, []byte(rest[0]))
		if err != nil {
			return err
		}
		if existed {
			fmt.Println("deleted")
		} else {
			fmt.Println("(not found)")
		}
	case "cas":
		var key, expect, value string
		if *absent {
			if err := need(2, "--absent KEY NEW"); err != nil {
				return err
			}
			key, value = rest[0], rest[1]
		} else {
			if err := need(3, "KEY EXPECTED NEW"); err != nil {
				return err
			}
			key, expect, value = rest[0], rest[1], rest[2]
		}
		ok, cur, err := cl.CAS(ctx, []byte(key), []byte(expect), *absent, []byte(value))
		if err != nil {
			return err
		}
		if ok {
			fmt.Println("ok")
		} else {
			if cur == nil {
				fmt.Println("compare failed (key does not exist)")
			} else {
				fmt.Printf("compare failed (current value %q)\n", cur)
			}
			os.Exit(4)
		}
	case "scan":
		var start, end []byte
		if len(rest) > 0 {
			start = []byte(rest[0])
		}
		if len(rest) > 1 {
			end = []byte(rest[1])
		}
		kvs, err := cl.Scan(ctx, start, end, *limit)
		if err != nil {
			return err
		}
		for _, kv := range kvs {
			fmt.Printf("%s\t%s\t(version %d)\n", kv.Key, kv.Value, kv.Version)
		}
	case "split":
		if err := need(1, "KEY"); err != nil {
			return err
		}
		g, err := cl.Split(ctx, []byte(rest[0]))
		if err != nil {
			return err
		}
		fmt.Printf("ok (new shard %d starts at %q)\n", g, rest[0])
	case "move":
		if err := need(3, "KEY FROM-NODE TO-NODE"); err != nil {
			return err
		}
		from, err1 := strconv.ParseUint(rest[1], 10, 64)
		to, err2 := strconv.ParseUint(rest[2], 10, 64)
		if err1 != nil || err2 != nil {
			return errors.New("node ids must be numbers")
		}
		if err := cl.Move(ctx, []byte(rest[0]), from, to); err != nil {
			return err
		}
		fmt.Println("ok")
	case "status":
		return printStatus(ctx, cl)
	}
	return nil
}

func printStatus(ctx context.Context, cl *client.Client) error {
	m, err := cl.ShardMap(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("shard map version %d\n", m.Version)
	for _, d := range m.Shards {
		end := fmt.Sprintf("%q", d.End)
		if d.End == nil {
			end = "+inf"
		}
		fmt.Printf("  shard %-4d [%q, %s)  epoch %d  voters %v", d.ID, d.Start, end, d.Epoch, d.Voters)
		if len(d.Learners) > 0 {
			fmt.Printf("  learners %v", d.Learners)
		}
		fmt.Println()
	}
	fmt.Println()
	for _, n := range m.Nodes {
		st, err := cl.Status(ctx, n.Addr)
		if err != nil {
			fmt.Printf("node %d (%s): unreachable: %v\n", n.ID, n.Addr, err)
			continue
		}
		fmt.Printf("node %d (%s):\n", n.ID, n.Addr)
		for _, g := range st.Groups {
			fmt.Printf("  group %-4d %-10s %-13s term %-4d leader %-3d commit %-7d applied %-7d", g.ID, g.Kind, g.Role, g.Term, g.Leader, g.Commit, g.Applied)
			if g.Kind == "data" {
				fmt.Printf(" keys %d", g.Keys)
			}
			fmt.Println()
		}
	}
	return nil
}
