package raft

import (
	"math/rand"
	"testing"
)

// This file holds a small in-memory network used by the Raft rule tests.
// Messages are delivered synchronously and recursively until the network
// is quiet. Nodes do not persist anything; their unstable log is enough to
// test the protocol rules.

func (r *raft) readMessages() []Message {
	msgs := r.msgs
	r.msgs = nil
	return msgs
}

type connem struct{ from, to uint64 }

type network struct {
	t       *testing.T
	peers   map[uint64]*raft
	storage map[uint64]*MemoryStorage
	dropm   map[connem]float64
	ignorem map[MessageType]bool
	// msgHook, if set, is called for every message. It may modify the
	// message; returning false drops it.
	msgHook func(*Message) bool
	rand    *rand.Rand
}

func newTestConfig(id uint64, election, heartbeat int, storage Storage) *Config {
	return &Config{
		ID:              id,
		ElectionTick:    election,
		HeartbeatTick:   heartbeat,
		Storage:         storage,
		MaxSizePerMsg:   noLimit,
		MaxInflightMsgs: 256,
		Rand:            rand.New(rand.NewSource(int64(id))),
	}
}

func newStorageWithVoters(ids ...uint64) *MemoryStorage {
	ms := NewMemoryStorage()
	ms.snapshot.Metadata.ConfState = ConfState{Voters: append([]uint64(nil), ids...)}
	return ms
}

func newTestRaft(id uint64, election, heartbeat int, storage Storage) *raft {
	return newRaft(newTestConfig(id, election, heartbeat, storage))
}

func idsBySize(n int) []uint64 {
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	return ids
}

// newNetwork creates n nodes with the given config tweak.
func newNetwork(t *testing.T, n int, tweak func(*Config)) *network {
	ids := idsBySize(n)
	nw := &network{
		t:       t,
		peers:   map[uint64]*raft{},
		storage: map[uint64]*MemoryStorage{},
		dropm:   map[connem]float64{},
		ignorem: map[MessageType]bool{},
		rand:    rand.New(rand.NewSource(1)),
	}
	for _, id := range ids {
		st := newStorageWithVoters(ids...)
		c := newTestConfig(id, 10, 1, st)
		if tweak != nil {
			tweak(c)
		}
		nw.storage[id] = st
		nw.peers[id] = newRaft(c)
	}
	return nw
}

// newNetworkFrom builds a network from pre-made nodes.
func newNetworkFrom(t *testing.T, peers ...*raft) *network {
	nw := &network{
		t:       t,
		peers:   map[uint64]*raft{},
		storage: map[uint64]*MemoryStorage{},
		dropm:   map[connem]float64{},
		ignorem: map[MessageType]bool{},
		rand:    rand.New(rand.NewSource(1)),
	}
	for _, p := range peers {
		nw.peers[p.id] = p
	}
	return nw
}

func (nw *network) send(msgs ...Message) {
	for len(msgs) > 0 {
		m := msgs[0]
		p, ok := nw.peers[m.To]
		msgs = msgs[1:]
		if !ok {
			continue
		}
		_ = p.Step(m)
		msgs = append(msgs, nw.filter(p.readMessages())...)
	}
}

func (nw *network) drop(from, to uint64, perc float64) { nw.dropm[connem{from, to}] = perc }

func (nw *network) cut(one, other uint64) {
	nw.drop(one, other, 2.0)
	nw.drop(other, one, 2.0)
}

func (nw *network) isolate(id uint64) {
	for nid := range nw.peers {
		if nid != id {
			nw.cut(id, nid)
		}
	}
}

func (nw *network) ignore(t MessageType) { nw.ignorem[t] = true }

func (nw *network) recover() {
	nw.dropm = map[connem]float64{}
	nw.ignorem = map[MessageType]bool{}
}

func (nw *network) filter(msgs []Message) []Message {
	var mm []Message
	for _, m := range msgs {
		if nw.ignorem[m.Type] {
			continue
		}
		if m.Type == MsgHup {
			panic("unexpected MsgHup")
		}
		if perc := nw.dropm[connem{m.From, m.To}]; perc > 0 && nw.rand.Float64() < perc {
			continue
		}
		if nw.msgHook != nil && !nw.msgHook(&m) {
			continue
		}
		mm = append(mm, m)
	}
	return mm
}

// elect makes id campaign and returns the network quiet afterwards.
func (nw *network) elect(id uint64) {
	nw.send(Message{From: id, To: id, Type: MsgHup})
}

func (nw *network) propose(id uint64, data string) {
	nw.send(Message{From: id, To: id, Type: MsgProp, Entries: []Entry{{Data: []byte(data)}}})
}

// tickAll ticks every node once and delivers the resulting messages.
func (nw *network) tickAll() {
	for _, id := range idsBySize(len(nw.peers)) {
		p, ok := nw.peers[id]
		if !ok {
			continue
		}
		p.tick()
		nw.send(nw.filter(p.readMessages())...)
	}
}

func mustTerm(t uint64, err error) uint64 {
	if err != nil {
		panic(err)
	}
	return t
}

// entsWithTerms builds a storage whose log has one entry per term given.
func storageWithTerms(voters []uint64, terms ...uint64) *MemoryStorage {
	st := newStorageWithVoters(voters...)
	for i, term := range terms {
		_ = st.Append([]Entry{{Index: uint64(i + 1), Term: term}})
	}
	return st
}

// nodeWithLog creates a node whose log has the given terms and whose term
// is the last of them.
func nodeWithLog(id uint64, voters []uint64, terms ...uint64) *raft {
	st := storageWithTerms(voters, terms...)
	r := newTestRaft(id, 10, 1, st)
	if len(terms) > 0 {
		r.Term = terms[len(terms)-1]
	}
	return r
}
