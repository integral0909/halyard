package sim

import (
	"fmt"
	"testing"

	"github.com/integral0909/halyard/linearize"
	"github.com/integral0909/halyard/meta"
	"github.com/integral0909/halyard/node"
	"github.com/integral0909/halyard/vfs"
	"github.com/integral0909/halyard/wire"
)

// do runs one operation with a fresh client and waits for it.
func do(t *testing.T, c *Cluster, op *Op) *wire.Response {
	t.Helper()
	cl := c.newClient(len(c.clients), uint64(5000+len(c.clients)))
	var got *wire.Response
	if op.Admin != 0 {
		op.OnDone = func(r *wire.Response) { got = r }
	} else {
		cl.NextOp = nil
	}
	before := len(c.history.Ops)
	cl.Run(op)
	c.RunWhile(20000, func() bool {
		return (op.Admin != 0 && got == nil) || (op.Admin == 0 && cl.op != nil)
	})
	if op.Admin != 0 {
		if got == nil {
			t.Fatalf("admin op %s did not finish", op.Admin)
		}
		return got
	}
	if len(c.history.Ops) == before {
		t.Fatalf("op %v did not finish", op.KV)
	}
	h := c.history.Ops[len(c.history.Ops)-1]
	out := h.Output.(linearize.KVOutput)
	resp := &wire.Response{Code: wire.CodeOK, Value: []byte(out.Value), Existed: out.Existed}
	if h.Input.(linearize.KVInput).Kind == linearize.KVGet && !out.Found {
		resp.Code = wire.CodeNotFound
	}
	if h.Input.(linearize.KVInput).Kind == linearize.KVCAS && !out.OK {
		resp.Code = wire.CodeCASFailed
	}
	return resp
}

func putOp(k, v string) *Op {
	return &Op{KV: linearize.KVInput{Kind: linearize.KVPut, Key: k, Value: v}}
}
func getOp(k string) *Op { return &Op{KV: linearize.KVInput{Kind: linearize.KVGet, Key: k}} }

func newTestCluster(t *testing.T, nodes int, tweak func(*node.Config)) *Cluster {
	t.Helper()
	c, err := New(Options{Seed: 1, Nodes: nodes, Host: tweak})
	if err != nil {
		t.Fatal(err)
	}
	c.RunFor(1000)
	return c
}

func TestScenarioPutGetAcrossRestart(t *testing.T) {
	c := newTestCluster(t, 3, func(cfg *node.Config) { cfg.SnapshotEntries = 20; cfg.CatchUpEntries = 5 })
	for i := 0; i < 50; i++ {
		do(t, c, putOp(fmt.Sprintf("k%d", i%7), fmt.Sprint(i)))
	}
	// Power loss: every node loses unsynced data.
	for _, id := range c.NodeIDs() {
		c.Crash(id)
	}
	for _, id := range c.NodeIDs() {
		if err := c.Restart(id); err != nil {
			t.Fatal(err)
		}
	}
	c.RunFor(1000)
	for i := 43; i < 50; i++ {
		r := do(t, c, getOp(fmt.Sprintf("k%d", i%7)))
		if r.Code != wire.CodeOK || string(r.Value) != fmt.Sprint(i) {
			t.Fatalf("k%d = %s %q, want %d", i%7, r.Code, r.Value, i)
		}
	}
	if c.Stats.Crashes != 3 {
		t.Fatalf("crashes = %d", c.Stats.Crashes)
	}
	c.CollectMetrics()
	if c.Stats.SnapshotsTaken == 0 {
		t.Fatalf("expected snapshots to be taken")
	}
}

func TestScenarioSplitRoutes(t *testing.T) {
	c := newTestCluster(t, 3, nil)
	for _, k := range []string{"a", "m", "z"} {
		do(t, c, putOp(k, "v-"+k))
	}
	r := do(t, c, &Op{Admin: wire.OpSplit, AdminKey: []byte("m")})
	if r.Code != wire.CodeOK {
		t.Fatalf("split: %s %s", r.Code, r.Err)
	}
	newGroup := r.Version
	c.RunFor(1000)
	for _, id := range c.NodeIDs() {
		if !c.Host(id).HasGroup(newGroup) {
			t.Fatalf("node %d has no replica of new group %d", id, newGroup)
		}
	}
	m, _ := c.Host(1).ShardMap()
	if len(m.Shards) != 2 {
		t.Fatalf("shard map has %d shards: %+v", len(m.Shards), m.Shards)
	}
	if d := m.Lookup([]byte("z")); d.ID != newGroup || string(d.Start) != "m" {
		t.Fatalf("z routes to %v", d)
	}
	if d := m.Lookup([]byte("a")); d.ID != meta.FirstDataGroup || string(d.End) != "m" {
		t.Fatalf("a routes to %v", d)
	}
	// Reads and writes on both sides work through the routing client.
	for _, k := range []string{"a", "m", "z"} {
		if g := do(t, c, getOp(k)); string(g.Value) != "v-"+k {
			t.Fatalf("get %s = %q", k, g.Value)
		}
		do(t, c, putOp(k, "w-"+k))
	}
	if g := do(t, c, getOp("z")); string(g.Value) != "w-z" {
		t.Fatalf("get z after split = %q", g.Value)
	}
}

func TestScenarioMoveReplica(t *testing.T) {
	c := newTestCluster(t, 4, nil)
	do(t, c, putOp("x", "1"))
	r := do(t, c, &Op{Admin: wire.OpMove, AdminKey: []byte("x"), From: 1, To: 4})
	for i := 0; i < 5 && r.Code == wire.CodeNotLeader; i++ {
		// The source was the leader and handed off; send the move again.
		r = do(t, c, &Op{Admin: wire.OpMove, AdminKey: []byte("x"), From: 1, To: 4})
	}
	if r.Code != wire.CodeOK {
		t.Fatalf("move: %s %s", r.Code, r.Err)
	}
	c.RunFor(1000)
	if c.Host(1).HasGroup(meta.FirstDataGroup) {
		t.Fatalf("node 1 still has the moved replica")
	}
	if !c.Host(4).HasGroup(meta.FirstDataGroup) {
		t.Fatalf("node 4 did not get the replica")
	}
	digest4, applied4, _ := c.Host(4).DataDigest(meta.FirstDataGroup)
	digest2, applied2, _ := c.Host(2).DataDigest(meta.FirstDataGroup)
	if applied4 != applied2 || string(digest4) != string(digest2) {
		t.Fatalf("replica on node 4 differs from node 2")
	}
	m, _ := c.Host(2).ShardMap()
	d := m.Shard(meta.FirstDataGroup)
	if containsID(d.Voters, 1) || !containsID(d.Voters, 4) {
		t.Fatalf("controller map not updated: %v", d)
	}
	// Moving back to node 1 is refused: its replica ID was retired.
	r = do(t, c, &Op{Admin: wire.OpMove, AdminKey: []byte("x"), From: 4, To: 1})
	if r.Code == wire.CodeOK {
		t.Fatalf("move back to a retired node succeeded")
	}
	if g := do(t, c, getOp("x")); string(g.Value) != "1" {
		t.Fatalf("get x = %q", g.Value)
	}
}

func TestScenarioLaggingReplicaGetsSnapshot(t *testing.T) {
	c := newTestCluster(t, 3, func(cfg *node.Config) { cfg.SnapshotEntries = 10; cfg.CatchUpEntries = 2 })
	c.Crash(3)
	for i := 0; i < 60; i++ {
		do(t, c, putOp(fmt.Sprintf("k%d", i%5), fmt.Sprint(i)))
	}
	if err := c.Restart(3); err != nil {
		t.Fatal(err)
	}
	c.RunFor(2000)
	c.CollectMetrics()
	if c.Stats.SnapshotsSent == 0 {
		t.Fatalf("expected a snapshot to be sent to the lagging node")
	}
	d1, a1, _ := c.Host(1).DataDigest(meta.FirstDataGroup)
	d3, a3, _ := c.Host(3).DataDigest(meta.FirstDataGroup)
	if a1 != a3 || string(d1) != string(d3) {
		t.Fatalf("node 3 did not catch up: applied %d vs %d", a3, a1)
	}
}

func TestScenarioTornWriteOnRestart(t *testing.T) {
	c, err := New(Options{Seed: 3, Crash: vfs.CrashOptions{KeepUnsynced: true, TornProb: 1}})
	if err != nil {
		t.Fatal(err)
	}
	c.RunFor(1000)
	for round := 0; round < 10; round++ {
		do(t, c, putOp("k", fmt.Sprint(round)))
		c.Crash(uint64(round%3 + 1))
		_ = c.Restart(uint64(round%3 + 1))
		c.RunFor(500)
	}
	if g := do(t, c, getOp("k")); string(g.Value) != "9" {
		t.Fatalf("k = %q, want 9", g.Value)
	}
}
