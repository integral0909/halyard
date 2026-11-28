package transport_test

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/integral0909/halyard/client"
	"github.com/integral0909/halyard/meta"
	"github.com/integral0909/halyard/node"
	"github.com/integral0909/halyard/transport"
)

type testCluster struct {
	t       *testing.T
	dir     string
	peers   map[uint64]string
	servers map[uint64]*transport.Server
}

func startCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	tc := &testCluster{t: t, dir: t.TempDir(), peers: map[uint64]string{}, servers: map[uint64]*transport.Server{}}
	lns := map[uint64]net.Listener{}
	for i := 1; i <= n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[uint64(i)] = ln
		tc.peers[uint64(i)] = ln.Addr().String()
	}
	for id, ln := range lns {
		tc.start(id, ln)
	}
	t.Cleanup(tc.stopAll)
	return tc
}

func (tc *testCluster) start(id uint64, ln net.Listener) {
	tc.t.Helper()
	var boot []uint64
	for i := uint64(1); i <= 3 && i <= uint64(len(tc.peers)); i++ {
		boot = append(boot, i)
	}
	srv, err := transport.Start(transport.Config{
		Node: node.Config{
			ID: id, DataDir: filepath.Join(tc.dir, strconv.FormatUint(id, 10)), Peers: tc.peers, Bootstrap: boot,
			ElectionTicks: 20, HeartbeatTicks: 2, SnapshotEntries: 200, CatchUpEntries: 20,
			Seed: int64(id), Logf: func(string, ...any) {},
		},
		Listener: ln,
		Listen:   tc.peers[id],
		Tick:     5 * time.Millisecond,
	})
	if err != nil {
		tc.t.Fatal(err)
	}
	tc.servers[id] = srv
}

func (tc *testCluster) stop(id uint64) {
	if s := tc.servers[id]; s != nil {
		s.Close()
		delete(tc.servers, id)
	}
}

func (tc *testCluster) restart(id uint64) {
	tc.t.Helper()
	var ln net.Listener
	var err error
	for i := 0; i < 50; i++ {
		if ln, err = net.Listen("tcp", tc.peers[id]); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		tc.t.Fatalf("relisten: %v", err)
	}
	tc.start(id, ln)
}

func (tc *testCluster) stopAll() {
	for id := range tc.servers {
		tc.stop(id)
	}
}

func (tc *testCluster) addrs() []string {
	var out []string
	for i := uint64(1); i <= uint64(len(tc.peers)); i++ {
		out = append(out, tc.peers[i])
	}
	return out
}

func (tc *testCluster) client() *client.Client {
	cl, err := client.New(client.Config{Addrs: tc.addrs(), Timeout: 10 * time.Second, AttemptTimeout: 500 * time.Millisecond})
	if err != nil {
		tc.t.Fatal(err)
	}
	tc.t.Cleanup(func() { cl.Close() })
	return cl
}

func (tc *testCluster) leaderOf(group uint64) uint64 {
	for id, s := range tc.servers {
		var lead uint64
		_ = s.Do(func(h *node.Host) { lead, _ = h.LeaderOf(group) })
		if lead == id {
			return id
		}
	}
	return 0
}

func TestEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("uses real TCP and timers")
	}
	tc := startCluster(t, 3)
	cl := tc.client()
	ctx := context.Background()

	// Basic operations.
	if _, err := cl.Put(ctx, []byte("apple"), []byte("red")); err != nil {
		t.Fatalf("put: %v", err)
	}
	v, ver, found, err := cl.Get(ctx, []byte("apple"))
	if err != nil || !found || string(v) != "red" || ver != 1 {
		t.Fatalf("get = %q v%d %v %v", v, ver, found, err)
	}
	ok, cur, err := cl.CAS(ctx, []byte("apple"), []byte("green"), false, []byte("yellow"))
	if err != nil || ok || string(cur) != "red" {
		t.Fatalf("failing cas = %v %q %v", ok, cur, err)
	}
	ok, _, err = cl.CAS(ctx, []byte("apple"), []byte("red"), false, []byte("green"))
	if err != nil || !ok {
		t.Fatalf("cas = %v %v", ok, err)
	}
	ok, _, err = cl.CAS(ctx, []byte("banana"), nil, true, []byte("yellow"))
	if err != nil || !ok {
		t.Fatalf("absent cas = %v %v", ok, err)
	}
	existed, err := cl.Delete(ctx, []byte("banana"))
	if err != nil || !existed {
		t.Fatalf("delete = %v %v", existed, err)
	}
	if _, _, found, _ := cl.Get(ctx, []byte("banana")); found {
		t.Fatalf("deleted key still found")
	}

	// Split and scan across shards.
	for _, k := range []string{"a", "c", "k", "n", "q", "x"} {
		if _, err := cl.Put(ctx, []byte(k), []byte("v"+k)); err != nil {
			t.Fatal(err)
		}
	}
	newGroup, err := cl.Split(ctx, []byte("m"))
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	kvs, err := cl.Scan(ctx, nil, nil, 0)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	var keys []string
	for _, kv := range kvs {
		keys = append(keys, string(kv.Key))
	}
	if fmt.Sprint(keys) != "[a apple c k n q x]" {
		t.Fatalf("scan = %v", keys)
	}
	if kvs, _ := cl.Scan(ctx, []byte("c"), []byte("q"), 3); len(kvs) != 3 || string(kvs[2].Key) != "n" {
		t.Fatalf("bounded scan = %v", kvs)
	}
	m, err := cl.ShardMap(ctx)
	if err != nil || m.Shard(newGroup) == nil {
		t.Fatalf("new group %d not in map: %v", newGroup, err)
	}

	// Concurrent CAS increments from several clients: every increment
	// must land exactly once.
	const workers, incs = 4, 25
	if _, err := cl.Put(ctx, []byte("counter"), []byte("0")); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := tc.client()
			for i := 0; i < incs; i++ {
				for {
					v, _, _, err := c.Get(ctx, []byte("counter"))
					if err != nil {
						errs <- err
						return
					}
					n, _ := strconv.Atoi(string(v))
					ok, _, err := c.CAS(ctx, []byte("counter"), v, false, []byte(strconv.Itoa(n+1)))
					if err != nil {
						errs <- err
						return
					}
					if ok {
						break
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("increment: %v", err)
	}
	if v, _, _, _ := cl.Get(ctx, []byte("counter")); string(v) != strconv.Itoa(workers*incs) {
		t.Fatalf("counter = %s, want %d", v, workers*incs)
	}

	// Stop the leader of the first shard; writes continue.
	lead := tc.leaderOf(meta.FirstDataGroup)
	if lead == 0 {
		t.Fatalf("no leader for group %d", meta.FirstDataGroup)
	}
	tc.stop(lead)
	for i := 0; i < 20; i++ {
		if _, err := cl.Put(ctx, []byte(fmt.Sprintf("after-%02d", i)), []byte("x")); err != nil {
			t.Fatalf("put with node %d down: %v", lead, err)
		}
	}
	// Restart it; it catches up from its log and the leader.
	tc.restart(lead)
	deadline := time.Now().Add(5 * time.Second)
	for {
		var applied, leaderApplied uint64
		_ = tc.servers[lead].Do(func(h *node.Host) { _, applied, _ = h.DataDigest(meta.FirstDataGroup) })
		other := tc.leaderOf(meta.FirstDataGroup)
		if other != 0 {
			_ = tc.servers[other].Do(func(h *node.Host) { _, leaderApplied, _ = h.DataDigest(meta.FirstDataGroup) })
		}
		if other != 0 && applied == leaderApplied && applied > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node %d did not catch up (applied %d, leader %d)", lead, applied, leaderApplied)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if v, _, found, err := cl.Get(ctx, []byte("after-19")); err != nil || !found || string(v) != "x" {
		t.Fatalf("get after restart = %q %v %v", v, found, err)
	}
	st, err := cl.Status(ctx, tc.peers[1])
	if err != nil || len(st.Groups) < 3 {
		t.Fatalf("status = %+v, %v", st, err)
	}
}

func TestMoveReplicaOverTCP(t *testing.T) {
	if testing.Short() {
		t.Skip("uses real TCP and timers")
	}
	tc := startCluster(t, 4)
	cl := tc.client()
	ctx := context.Background()
	for i := 0; i < 30; i++ {
		if _, err := cl.Put(ctx, []byte(fmt.Sprintf("key-%02d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := cl.Move(ctx, []byte("key-00"), 2, 4); err != nil {
		t.Fatalf("move: %v", err)
	}
	m, err := cl.ShardMap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	d := m.Shard(meta.FirstDataGroup)
	if fmt.Sprint(d.Voters) != "[1 3 4]" {
		t.Fatalf("voters after move = %v", d.Voters)
	}
	v, _, found, err := cl.Get(ctx, []byte("key-29"))
	if err != nil || !found || string(v) != "v" {
		t.Fatalf("get after move = %q %v %v", v, found, err)
	}
	var has bool
	deadline := time.Now().Add(3 * time.Second)
	for {
		_ = tc.servers[2].Do(func(h *node.Host) { has = h.HasGroup(meta.FirstDataGroup) })
		if !has {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node 2 still has the replica")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
