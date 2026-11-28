package meta

import (
	"bytes"
	"testing"
)

func TestReportKeepsNewestAndRoutes(t *testing.T) {
	s := NewState([]NodeDesc{{ID: 2, Addr: "b"}, {ID: 1, Addr: "a"}}, []uint64{3, 1, 2})
	m := s.Map()
	if m.Nodes[0].ID != 1 || m.Shards[0].ID != FirstDataGroup || len(m.Shards[0].Voters) != 3 {
		t.Fatalf("initial map %+v", m)
	}
	id, err := s.Apply(EncodeAlloc())
	if err != nil || id != 3 {
		t.Fatalf("alloc = %d, %v", id, err)
	}
	// The right half of a split is reported first.
	right := ShardDesc{ID: 3, Start: []byte("m"), Epoch: 2, Voters: []uint64{1, 2, 3}}
	if v, _ := s.Apply(EncodeReport(&right)); v != 1 {
		t.Fatalf("report not accepted")
	}
	m = s.Map()
	if d := m.Lookup([]byte("z")); d.ID != 3 {
		t.Fatalf("z routes to %d, want 3 (higher epoch wins)", d.ID)
	}
	if d := m.Lookup([]byte("a")); d.ID != FirstDataGroup {
		t.Fatalf("a routes to %d", d.ID)
	}
	left := ShardDesc{ID: FirstDataGroup, End: []byte("m"), Epoch: 2, Voters: []uint64{1, 2, 3}}
	s.Apply(EncodeReport(&left))
	// A stale report is ignored.
	stale := ShardDesc{ID: FirstDataGroup, Epoch: 1, Voters: []uint64{1, 2, 3}}
	if v, _ := s.Apply(EncodeReport(&stale)); v != 0 {
		t.Fatalf("stale report accepted")
	}
	m = s.Map()
	if len(m.Shards) != 2 || !bytes.Equal(m.Shards[0].End, []byte("m")) || m.Shards[1].ID != 3 {
		t.Fatalf("map %+v", m.Shards)
	}
	// A membership change bumps ConfIndex and is accepted.
	moved := left
	moved.ConfIndex = 40
	moved.Voters = []uint64{2, 3, 4}
	if v, _ := s.Apply(EncodeReport(&moved)); v != 1 {
		t.Fatalf("conf change report not accepted")
	}
	r, err := RestoreState(s.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(r.Snapshot(), s.Snapshot()) {
		t.Fatalf("snapshot round trip differs")
	}
}

func TestCoveredDescriptorsAreDropped(t *testing.T) {
	s := NewState(nil, []uint64{1})
	s.Apply(EncodeReport(&ShardDesc{ID: 3, Start: []byte("a"), End: []byte("m"), Epoch: 2}))
	s.Apply(EncodeReport(&ShardDesc{ID: 4, Start: []byte("m"), Epoch: 2}))
	// Group 2 still says [nil, inf) at epoch 1, but [a, inf) is covered
	// and [nil, a) is not, so it stays until it reports its new range.
	if len(s.Map().Shards) != 3 {
		t.Fatalf("shards %+v", s.Map().Shards)
	}
	s.Apply(EncodeReport(&ShardDesc{ID: 5, End: []byte("a"), Epoch: 2}))
	if n := len(s.Map().Shards); n != 3 {
		t.Fatalf("covered shard not dropped: %+v", s.Map().Shards)
	}
}
