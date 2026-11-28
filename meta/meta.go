// Package meta holds the shard map and the controller state machine that
// replicates it.
//
// The controller is an ordinary Raft group (group 1) whose state is the
// list of nodes and the list of shards. Each shard is a key range served
// by its own Raft group. Shard leaders report their descriptor (range,
// epoch, members) to the controller, and the controller keeps the newest
// one it has seen for each group. Clients read the map and route by key.
package meta

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/integral0909/halyard/internal/codec"
)

// ControllerGroup is the Raft group that stores the shard map.
const ControllerGroup uint64 = 1

// FirstDataGroup is the group created at bootstrap that covers all keys.
const FirstDataGroup uint64 = 2

// ShardDesc describes one shard.
type ShardDesc struct {
	ID    uint64
	Start []byte
	// End is exclusive; nil means no upper bound.
	End []byte
	// Epoch increases with every split of the shard's range.
	Epoch uint64
	// ConfIndex is the log index of the last membership change.
	ConfIndex uint64
	Voters    []uint64
	Learners  []uint64
}

// Contains reports whether key is in the shard's range.
func (d *ShardDesc) Contains(key []byte) bool {
	return bytes.Compare(key, d.Start) >= 0 && (d.End == nil || bytes.Compare(key, d.End) < 0)
}

// Newer reports whether d is a later version of the same shard than o.
func (d *ShardDesc) Newer(o *ShardDesc) bool {
	if d.Epoch != o.Epoch {
		return d.Epoch > o.Epoch
	}
	return d.ConfIndex > o.ConfIndex
}

// Equal compares two descriptors.
func (d *ShardDesc) Equal(o *ShardDesc) bool {
	w1, w2 := codec.NewWriter(64), codec.NewWriter(64)
	d.Encode(w1)
	o.Encode(w2)
	return bytes.Equal(w1.Buf, w2.Buf)
}

func (d *ShardDesc) String() string {
	end := fmt.Sprintf("%q", d.End)
	if d.End == nil {
		end = "+inf"
	}
	return fmt.Sprintf("shard %d [%q, %s) epoch %d voters %v learners %v", d.ID, d.Start, end, d.Epoch, d.Voters, d.Learners)
}

// Encode appends the descriptor to w.
func (d *ShardDesc) Encode(w *codec.Writer) {
	w.Uvarint(d.ID)
	w.Bytes(d.Start)
	w.Bool(d.End != nil)
	w.Bytes(d.End)
	w.Uvarint(d.Epoch)
	w.Uvarint(d.ConfIndex)
	w.Uvarints(d.Voters)
	w.Uvarints(d.Learners)
}

// DecodeShardDesc reads a descriptor.
func DecodeShardDesc(r *codec.Reader) ShardDesc {
	d := ShardDesc{ID: r.Uvarint(), Start: r.Bytes()}
	hasEnd := r.Bool()
	d.End = r.Bytes()
	if hasEnd && d.End == nil {
		d.End = []byte{}
	} else if !hasEnd {
		d.End = nil
	}
	d.Epoch = r.Uvarint()
	d.ConfIndex = r.Uvarint()
	d.Voters = r.Uvarints()
	d.Learners = r.Uvarints()
	return d
}

// NodeDesc is a node and its address.
type NodeDesc struct {
	ID   uint64
	Addr string
}

// ShardMap is the routing table.
type ShardMap struct {
	// Version increases with every change.
	Version uint64
	Nodes   []NodeDesc
	// Shards are sorted by Start, then by ID.
	Shards []ShardDesc
	// NextGroup is the next unused group ID.
	NextGroup uint64
}

// Lookup returns the shard for key. When stale entries overlap (a split
// was reported for one half but not yet the other) the one with the
// highest epoch wins: a split always gives both halves a higher epoch
// than their parent.
func (m *ShardMap) Lookup(key []byte) *ShardDesc {
	var best *ShardDesc
	for i := range m.Shards {
		d := &m.Shards[i]
		if d.Contains(key) && (best == nil || d.Epoch > best.Epoch) {
			best = d
		}
	}
	return best
}

// Shard returns the descriptor of group id.
func (m *ShardMap) Shard(id uint64) *ShardDesc {
	for i := range m.Shards {
		if m.Shards[i].ID == id {
			return &m.Shards[i]
		}
	}
	return nil
}

// Addr returns the address of node id.
func (m *ShardMap) Addr(id uint64) string {
	for _, n := range m.Nodes {
		if n.ID == id {
			return n.Addr
		}
	}
	return ""
}

// Encode serializes the map.
func (m *ShardMap) Encode(w *codec.Writer) {
	w.Uvarint(m.Version)
	w.Uvarint(m.NextGroup)
	w.Uvarint(uint64(len(m.Nodes)))
	for _, n := range m.Nodes {
		w.Uvarint(n.ID)
		w.String(n.Addr)
	}
	w.Uvarint(uint64(len(m.Shards)))
	for i := range m.Shards {
		m.Shards[i].Encode(w)
	}
}

// DecodeShardMap reads a map.
func DecodeShardMap(r *codec.Reader) (ShardMap, error) {
	var m ShardMap
	m.Version = r.Uvarint()
	m.NextGroup = r.Uvarint()
	n := r.Uvarint()
	if n > uint64(r.Len()) {
		return m, fmt.Errorf("meta: corrupt map")
	}
	for i := uint64(0); i < n; i++ {
		m.Nodes = append(m.Nodes, NodeDesc{ID: r.Uvarint(), Addr: r.String()})
	}
	s := r.Uvarint()
	if s > uint64(r.Len()) {
		return m, fmt.Errorf("meta: corrupt map")
	}
	for i := uint64(0); i < s; i++ {
		m.Shards = append(m.Shards, DecodeShardDesc(r))
	}
	return m, r.Err()
}

// Clone returns a deep copy.
func (m *ShardMap) Clone() ShardMap {
	w := codec.NewWriter(256)
	m.Encode(w)
	c, _ := DecodeShardMap(codec.NewReader(w.Buf))
	return c
}

func (m *ShardMap) sortShards() {
	sort.Slice(m.Shards, func(i, j int) bool {
		if c := bytes.Compare(m.Shards[i].Start, m.Shards[j].Start); c != 0 {
			return c < 0
		}
		return m.Shards[i].ID < m.Shards[j].ID
	})
}

// Controller commands.
const (
	CmdReport byte = 1
	CmdAlloc  byte = 2
)

// EncodeReport builds a command that records a shard descriptor.
func EncodeReport(d *ShardDesc) []byte {
	w := codec.NewWriter(64)
	w.Byte(CmdReport)
	d.Encode(w)
	return w.Buf
}

// EncodeAlloc builds a command that allocates a new group ID.
func EncodeAlloc() []byte { return []byte{CmdAlloc} }

// State is the controller state machine.
type State struct {
	m ShardMap
}

// NewState returns the initial controller state for a new cluster: all
// nodes, and one shard covering every key on the given voters.
func NewState(nodes []NodeDesc, voters []uint64) *State {
	ns := append([]NodeDesc(nil), nodes...)
	sort.Slice(ns, func(i, j int) bool { return ns[i].ID < ns[j].ID })
	vs := append([]uint64(nil), voters...)
	sort.Slice(vs, func(i, j int) bool { return vs[i] < vs[j] })
	return &State{m: ShardMap{
		Version:   1,
		Nodes:     ns,
		Shards:    []ShardDesc{{ID: FirstDataGroup, Epoch: 1, Voters: vs}},
		NextGroup: FirstDataGroup + 1,
	}}
}

// Map returns a copy of the shard map.
func (s *State) Map() ShardMap { return s.m.Clone() }

// Apply executes a controller command. For CmdAlloc the result is the new
// group ID; for CmdReport it is 1 if the descriptor was accepted.
func (s *State) Apply(cmd []byte) (uint64, error) {
	if len(cmd) == 0 {
		return 0, fmt.Errorf("meta: empty command")
	}
	r := codec.NewReader(cmd[1:])
	switch cmd[0] {
	case CmdAlloc:
		id := s.m.NextGroup
		s.m.NextGroup++
		s.m.Version++
		return id, nil
	case CmdReport:
		d := DecodeShardDesc(r)
		if r.Err() != nil {
			return 0, r.Err()
		}
		if d.ID >= s.m.NextGroup {
			s.m.NextGroup = d.ID + 1
		}
		if cur := s.m.Shard(d.ID); cur != nil {
			if !d.Newer(cur) {
				return 0, nil
			}
			*cur = d
		} else {
			s.m.Shards = append(s.m.Shards, d)
		}
		s.dropCovered()
		s.m.sortShards()
		s.m.Version++
		return 1, nil
	}
	return 0, fmt.Errorf("meta: unknown command %d", cmd[0])
}

// dropCovered removes stale descriptors whose whole range is covered by
// shards with higher epochs.
func (s *State) dropCovered() {
	keep := s.m.Shards[:0]
	for i := range s.m.Shards {
		d := s.m.Shards[i]
		if !s.covered(&d) {
			keep = append(keep, d)
		}
	}
	s.m.Shards = keep
}

func (s *State) covered(d *ShardDesc) bool {
	// Walk from d.Start through shards with a higher epoch.
	pos := d.Start
	for {
		var next *ShardDesc
		for i := range s.m.Shards {
			o := &s.m.Shards[i]
			if o.ID != d.ID && o.Epoch > d.Epoch && o.Contains(pos) {
				next = o
				break
			}
		}
		if next == nil {
			return false
		}
		if next.End == nil {
			return true
		}
		if d.End != nil && bytes.Compare(next.End, d.End) >= 0 {
			return true
		}
		pos = next.End
	}
}

// Snapshot encodes the state.
func (s *State) Snapshot() []byte {
	w := codec.NewWriter(256)
	s.m.Encode(w)
	return w.Buf
}

// RestoreState decodes a snapshot.
func RestoreState(data []byte) (*State, error) {
	m, err := DecodeShardMap(codec.NewReader(data))
	if err != nil {
		return nil, err
	}
	return &State{m: m}, nil
}
