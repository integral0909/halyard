package raft

import (
	"fmt"
	"math/rand"
	"testing"
)

// rawCluster drives RawNodes through the full Ready/Advance cycle with
// MemoryStorage as stable storage.
type rawCluster struct {
	t       *testing.T
	nodes   map[uint64]*RawNode
	storage map[uint64]*MemoryStorage
	applied map[uint64][]string
	down    map[uint64]bool
	reads   map[uint64][]ReadState
	queue   []Message
	rng     *rand.Rand
}

func newRawCluster(t *testing.T, n int) *rawCluster {
	c := &rawCluster{
		t:       t,
		nodes:   map[uint64]*RawNode{},
		storage: map[uint64]*MemoryStorage{},
		applied: map[uint64][]string{},
		down:    map[uint64]bool{},
		reads:   map[uint64][]ReadState{},
		rng:     rand.New(rand.NewSource(7)),
	}
	ids := idsBySize(n)
	for _, id := range ids {
		st := NewMemoryStorage()
		_ = st.ApplySnapshot(Snapshot{Metadata: SnapshotMetadata{Index: 1, Term: 1, ConfState: ConfState{Voters: ids}}})
		c.storage[id] = st
		c.start(id)
	}
	return c
}

func (c *rawCluster) start(id uint64) {
	st := c.storage[id]
	snap, _ := st.Snapshot()
	rn, err := NewRawNode(&Config{
		ID: id, ElectionTick: 10, HeartbeatTick: 1, Storage: st,
		Applied: snap.Metadata.Index, PreVote: true, CheckQuorum: true,
		Rand: rand.New(rand.NewSource(int64(id))),
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = rn
}

func (c *rawCluster) process() {
	for round := 0; round < 1000; round++ {
		progress := false
		for _, id := range idsBySize(len(c.storage)) {
			rn := c.nodes[id]
			if rn == nil || c.down[id] || !rn.HasReady() {
				continue
			}
			progress = true
			rd := rn.Ready()
			st := c.storage[id]
			if !rd.Snapshot.IsEmpty() {
				_ = st.ApplySnapshot(rd.Snapshot)
			}
			if err := st.Append(rd.Entries); err != nil {
				c.t.Fatal(err)
			}
			if !rd.HardState.IsEmpty() {
				st.SetHardState(rd.HardState)
			}
			c.queue = append(c.queue, rd.Messages...)
			c.reads[id] = append(c.reads[id], rd.ReadStates...)
			for _, e := range rd.CommittedEntries {
				switch e.Type {
				case EntryNormal:
					if len(e.Data) > 0 {
						c.applied[id] = append(c.applied[id], string(e.Data))
					}
				case EntryConfChange:
					cc, err := UnmarshalConfChange(e.Data)
					if err != nil {
						c.t.Fatal(err)
					}
					rn.ApplyConfChange(cc)
				}
			}
			rn.Advance(rd)
		}
		if len(c.queue) > 0 {
			progress = true
			msgs := c.queue
			c.queue = nil
			for _, m := range msgs {
				if c.down[m.To] || c.down[m.From] || c.nodes[m.To] == nil {
					continue
				}
				_ = c.nodes[m.To].Step(m)
			}
		}
		if !progress {
			return
		}
	}
	c.t.Fatalf("cluster did not quiesce")
}

func (c *rawCluster) tick(n int) {
	for i := 0; i < n; i++ {
		for _, id := range idsBySize(len(c.storage)) {
			if rn := c.nodes[id]; rn != nil && !c.down[id] {
				rn.Tick()
			}
		}
		c.process()
	}
}

func (c *rawCluster) leader() uint64 {
	for id, rn := range c.nodes {
		if c.down[id] {
			continue
		}
		if _, _, st := rn.BasicStatus(); st == StateLeader {
			return id
		}
	}
	return None
}

func TestRawNodeClusterReplicates(t *testing.T) {
	c := newRawCluster(t, 3)
	c.tick(50)
	lead := c.leader()
	if lead == None {
		t.Fatal("no leader")
	}
	for i := 0; i < 20; i++ {
		if err := c.nodes[lead].Propose([]byte(fmt.Sprintf("p%d", i))); err != nil {
			t.Fatal(err)
		}
		c.process()
	}
	c.tick(5)
	for id := uint64(1); id <= 3; id++ {
		if len(c.applied[id]) != 20 {
			t.Fatalf("node %d applied %d entries, want 20", id, len(c.applied[id]))
		}
	}
}

func TestRawNodeRestartKeepsLog(t *testing.T) {
	c := newRawCluster(t, 3)
	c.tick(50)
	lead := c.leader()
	for i := 0; i < 5; i++ {
		_ = c.nodes[lead].Propose([]byte(fmt.Sprintf("p%d", i)))
		c.process()
	}
	// Restart every node from its storage.
	for id := uint64(1); id <= 3; id++ {
		c.applied[id] = nil
		c.start(id)
	}
	c.tick(60)
	for id := uint64(1); id <= 3; id++ {
		if len(c.applied[id]) != 5 {
			t.Fatalf("node %d re-applied %d entries, want 5", id, len(c.applied[id]))
		}
	}
	if c.leader() == None {
		t.Fatal("no leader after restart")
	}
}

func TestRawNodeLeaderFailover(t *testing.T) {
	c := newRawCluster(t, 3)
	c.tick(50)
	old := c.leader()
	_ = c.nodes[old].Propose([]byte("before"))
	c.process()
	c.down[old] = true
	c.tick(60)
	lead := c.leader()
	if lead == None || lead == old {
		t.Fatalf("no new leader (old %d, new %d)", old, lead)
	}
	_ = c.nodes[lead].Propose([]byte("after"))
	c.process()
	delete(c.down, old)
	c.tick(20)
	for id := uint64(1); id <= 3; id++ {
		if fmt.Sprint(c.applied[id]) != "[before after]" {
			t.Fatalf("node %d applied %v", id, c.applied[id])
		}
	}
}

func TestRawNodeConfChangeAndReadIndex(t *testing.T) {
	c := newRawCluster(t, 3)
	c.tick(50)
	lead := c.leader()
	// Add node 4 as a learner.
	c.storage[4] = NewMemoryStorage()
	c.start(4)
	if err := c.nodes[lead].ProposeConfChange(ConfChange{Type: ConfChangeAddLearner, NodeID: 4}); err != nil {
		t.Fatal(err)
	}
	c.tick(10)
	st := c.nodes[lead].Status()
	if !st.Config.IsLearner(4) {
		t.Fatalf("node 4 not a learner: %+v", st.Config)
	}
	if st.Progress[4].Match != st.LastIndex {
		t.Fatalf("learner match %d, last %d", st.Progress[4].Match, st.LastIndex)
	}
	if err := c.nodes[lead].ProposeConfChange(ConfChange{Type: ConfChangeAddNode, NodeID: 4}); err != nil {
		t.Fatal(err)
	}
	c.tick(10)
	if st := c.nodes[4].Status(); !st.Config.IsVoter(4) {
		t.Fatalf("node 4 config %+v", st.Config)
	}
	// ReadIndex on the leader and on a follower.
	follower := lead%3 + 1
	_ = c.nodes[lead].Propose([]byte("w"))
	c.process()
	if err := c.nodes[lead].ReadIndex([]byte("r1")); err != nil {
		t.Fatal(err)
	}
	if err := c.nodes[follower].ReadIndex([]byte("r2")); err != nil {
		t.Fatal(err)
	}
	c.process()
	commit := c.nodes[lead].Status().HardState.Commit
	for _, x := range []struct {
		id  uint64
		ctx string
	}{{lead, "r1"}, {follower, "r2"}} {
		rs := c.reads[x.id]
		if len(rs) != 1 || string(rs[0].RequestCtx) != x.ctx || rs[0].Index != commit {
			t.Fatalf("node %d read states %v, want ctx %s index %d", x.id, rs, x.ctx, commit)
		}
	}
}

func TestRawNodeTransferLeadership(t *testing.T) {
	c := newRawCluster(t, 3)
	c.tick(50)
	lead := c.leader()
	target := lead%3 + 1
	c.nodes[lead].TransferLeadership(target)
	c.process()
	c.tick(3)
	if l := c.leader(); l != target {
		t.Fatalf("leader = %d, want %d", l, target)
	}
}

func TestMemoryStorageCompactAndAppend(t *testing.T) {
	st := NewMemoryStorage()
	for i := uint64(1); i <= 10; i++ {
		if err := st.Append([]Entry{{Index: i, Term: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.CreateSnapshot(5, &ConfState{Voters: []uint64{1}}, []byte("d")); err != nil {
		t.Fatal(err)
	}
	if err := st.Compact(5); err != nil {
		t.Fatal(err)
	}
	if fi, _ := st.FirstIndex(); fi != 6 {
		t.Fatalf("first = %d, want 6", fi)
	}
	if _, err := st.Entries(4, 7, noLimit); err != ErrCompacted {
		t.Fatalf("err = %v, want ErrCompacted", err)
	}
	if term, _ := st.Term(5); term != 1 {
		t.Fatalf("term(5) = %d", term)
	}
	// Overwrite from index 8 with a new term.
	if err := st.Append([]Entry{{Index: 8, Term: 2}}); err != nil {
		t.Fatal(err)
	}
	if li, _ := st.LastIndex(); li != 8 {
		t.Fatalf("last = %d, want 8", li)
	}
	ents, _ := st.Entries(6, 9, 0)
	if len(ents) != 1 {
		t.Fatalf("size limit should return one entry, got %d", len(ents))
	}
	if err := st.Append([]Entry{{Index: 12, Term: 2}}); err == nil {
		t.Fatalf("append with a gap should fail")
	}
}
