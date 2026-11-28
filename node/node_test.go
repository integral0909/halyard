package node

import (
	"bytes"
	"testing"

	"github.com/integral0909/halyard/meta"
	"github.com/integral0909/halyard/raft"
	"github.com/integral0909/halyard/vfs"
	"github.com/integral0909/halyard/wire"
)

// queueTransport collects envelopes; the test delivers them by hand.
type queueTransport struct {
	from  uint64
	queue *[]delivery
}

type delivery struct {
	to  uint64
	env *wire.Envelope
}

func (q *queueTransport) Send(to uint64, env *wire.Envelope) {
	*q.queue = append(*q.queue, delivery{to: to, env: env})
}

type miniCluster struct {
	hosts map[uint64]*Host
	fss   map[uint64]*vfs.MemFS
	queue []delivery
}

func newMini(t *testing.T, n int) *miniCluster {
	t.Helper()
	mc := &miniCluster{hosts: map[uint64]*Host{}, fss: map[uint64]*vfs.MemFS{}}
	for i := uint64(1); i <= uint64(n); i++ {
		mc.fss[i] = vfs.NewMemFS()
		mc.start(t, i)
	}
	return mc
}

func (mc *miniCluster) start(t *testing.T, id uint64) {
	t.Helper()
	peers := map[uint64]string{}
	for i := range mc.fss {
		peers[i] = "n"
	}
	h, err := NewHost(Config{ID: id, DataDir: "/d", FS: mc.fss[id], Peers: peers, Bootstrap: []uint64{1, 2, 3}, Seed: 1},
		&queueTransport{from: id, queue: &mc.queue})
	if err != nil {
		t.Fatal(err)
	}
	mc.hosts[id] = h
}

func (mc *miniCluster) run(ticks int) {
	for i := 0; i < ticks; i++ {
		for id := uint64(1); id <= uint64(len(mc.hosts)); id++ {
			if h := mc.hosts[id]; h != nil {
				h.Tick()
			}
		}
		for len(mc.queue) > 0 {
			d := mc.queue[0]
			mc.queue = mc.queue[1:]
			if h := mc.hosts[d.to]; h != nil {
				h.HandleEnvelope(d.env)
			}
		}
	}
}

func (mc *miniCluster) leader(group uint64) *Host {
	for id, h := range mc.hosts {
		if lead, _ := h.LeaderOf(group); lead == id {
			return h
		}
	}
	return nil
}

func TestBootstrapIsIdentical(t *testing.T) {
	mc := newMini(t, 3)
	var first []byte
	for id := uint64(1); id <= 3; id++ {
		m, ok := mc.hosts[id].ShardMap()
		if !ok {
			t.Fatalf("node %d has no controller replica", id)
		}
		digest, _, ok := mc.hosts[id].DataDigest(meta.FirstDataGroup)
		if !ok {
			t.Fatalf("node %d has no first data group", id)
		}
		if first == nil {
			first = digest
		} else if !bytes.Equal(first, digest) {
			t.Fatalf("node %d bootstrapped different data", id)
		}
		if len(m.Shards) != 1 || len(m.Nodes) != 3 {
			t.Fatalf("node %d map %+v", id, m)
		}
	}
}

func TestWritesAndLeaderRouting(t *testing.T) {
	mc := newMini(t, 3)
	mc.run(60)
	lead := mc.leader(meta.FirstDataGroup)
	if lead == nil {
		t.Fatal("no leader")
	}
	var got *wire.Response
	lead.HandleRequest(&wire.Request{Op: wire.OpPut, Group: meta.FirstDataGroup, Key: []byte("k"), Value: []byte("v"), ClientID: 1, Seq: 1},
		func(r *wire.Response) { got = r })
	mc.run(5)
	if got == nil || got.Code != wire.CodeOK || got.Version != 1 {
		t.Fatalf("put response %+v", got)
	}
	// A follower redirects.
	for id, h := range mc.hosts {
		if h == lead {
			continue
		}
		var r *wire.Response
		h.HandleRequest(&wire.Request{Op: wire.OpGet, Group: meta.FirstDataGroup, Key: []byte("k")}, func(x *wire.Response) { r = x })
		if r == nil || r.Code != wire.CodeNotLeader || r.Leader != lead.ID() {
			t.Fatalf("node %d answered %+v, want a redirect to %d", id, r, lead.ID())
		}
	}
	var read *wire.Response
	lead.HandleRequest(&wire.Request{Op: wire.OpGet, Group: meta.FirstDataGroup, Key: []byte("k")}, func(x *wire.Response) { read = x })
	mc.run(3)
	if read == nil || read.Code != wire.CodeOK || string(read.Value) != "v" {
		t.Fatalf("read %+v", read)
	}
	// Retrying the same session sequence number does not apply twice.
	var again *wire.Response
	lead.HandleRequest(&wire.Request{Op: wire.OpPut, Group: meta.FirstDataGroup, Key: []byte("k"), Value: []byte("v"), ClientID: 1, Seq: 1},
		func(r *wire.Response) { again = r })
	mc.run(5)
	if again == nil || again.Version != 1 {
		t.Fatalf("retried put %+v, want version 1 from the session cache", again)
	}
}

func TestTombstoneSurvivesRestart(t *testing.T) {
	mc := newMini(t, 3)
	h := mc.hosts[3]
	r := h.groups[meta.FirstDataGroup]
	h.destroy(r, true)
	h.Close()
	mc.start(t, 3)
	if mc.hosts[3].HasGroup(meta.FirstDataGroup) {
		t.Fatalf("destroyed group came back after restart")
	}
	if err := mc.hosts[3].createReplica(meta.FirstDataGroup); err == nil {
		t.Fatalf("re-adding a tombstoned group was allowed")
	}
}

func TestEntryEncoding(t *testing.T) {
	data := encodeEntry(entKV, 42, 7, []byte("payload"))
	kind, id, origin, payload, err := decodeEntry(data)
	if err != nil || kind != entKV || id != 42 || origin != 7 || string(payload) != "payload" {
		t.Fatalf("decode = %d %d %d %q %v", kind, id, origin, payload, err)
	}
}

// TestStaleEntryDoesNotAnswerNewProposal covers a bug found by the
// simulator: after a restart, an entry proposed by the previous run of a
// node committed and carried the same proposal ID as a new proposal, so
// the new request got the old command's result.
func TestStaleEntryDoesNotAnswerNewProposal(t *testing.T) {
	mc := newMini(t, 3)
	mc.run(60)
	lead := mc.leader(meta.FirstDataGroup)
	if lead == nil {
		t.Fatal("no leader")
	}
	r := lead.groups[meta.FirstDataGroup]
	var got []outcome
	r.propose(entKV, []byte("new command"), func(o outcome) { got = append(got, o) })
	id := lead.nextID
	// An entry with the same origin and ID but different content, as if
	// left over from before a restart.
	stale := raft.Entry{Index: r.applied + 1, Term: r.term, Data: encodeEntry(entKV, id, lead.ID(), []byte{0})}
	r.applyEntry(stale)
	if len(got) != 0 {
		t.Fatalf("stale entry completed the new proposal: %+v", got)
	}
	mc.run(5)
	if len(got) != 1 {
		t.Fatalf("the real entry did not complete the proposal: %+v", got)
	}
}
