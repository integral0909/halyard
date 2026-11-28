// Package raft implements the Raft consensus algorithm as a deterministic
// state machine. It does no I/O of its own. The caller feeds it messages and
// clock ticks, and it returns a Ready value that lists entries to persist,
// messages to send and committed entries to apply. The design follows the
// one used by etcd: the library owns the protocol rules and the caller owns
// the disk, the network and the clock.
package raft

import (
	"errors"
	"fmt"
	"sort"

	"github.com/integral0909/halyard/internal/codec"
)

// None is the zero node ID. It means "no node" (no leader, no vote).
const None uint64 = 0

// StateType is the role of a node.
type StateType uint8

// The roles a node can be in.
const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
	StatePreCandidate
)

func (s StateType) String() string {
	switch s {
	case StateFollower:
		return "follower"
	case StateCandidate:
		return "candidate"
	case StateLeader:
		return "leader"
	case StatePreCandidate:
		return "pre-candidate"
	}
	return fmt.Sprintf("state(%d)", uint8(s))
}

// MessageType identifies a Raft message.
type MessageType uint8

// Message types. Local messages (Hup, Beat, Prop, CheckQuorum,
// TransferLeader, SnapStatus, Unreachable) never travel on the network,
// except that Prop, ReadIndex and TransferLeader may be forwarded by a
// follower to the leader.
const (
	MsgHup MessageType = iota
	MsgBeat
	MsgProp
	MsgApp
	MsgAppResp
	MsgVote
	MsgVoteResp
	MsgSnap
	MsgHeartbeat
	MsgHeartbeatResp
	MsgUnreachable
	MsgSnapStatus
	MsgCheckQuorum
	MsgTransferLeader
	MsgTimeoutNow
	MsgReadIndex
	MsgReadIndexResp
	MsgPreVote
	MsgPreVoteResp
)

var msgNames = [...]string{
	"MsgHup", "MsgBeat", "MsgProp", "MsgApp", "MsgAppResp", "MsgVote",
	"MsgVoteResp", "MsgSnap", "MsgHeartbeat", "MsgHeartbeatResp",
	"MsgUnreachable", "MsgSnapStatus", "MsgCheckQuorum", "MsgTransferLeader",
	"MsgTimeoutNow", "MsgReadIndex", "MsgReadIndexResp", "MsgPreVote",
	"MsgPreVoteResp",
}

func (t MessageType) String() string {
	if int(t) < len(msgNames) {
		return msgNames[t]
	}
	return fmt.Sprintf("MsgType(%d)", uint8(t))
}

// IsLocal reports whether the message type is only used inside one node.
func (t MessageType) IsLocal() bool {
	switch t {
	case MsgHup, MsgBeat, MsgUnreachable, MsgSnapStatus, MsgCheckQuorum:
		return true
	}
	return false
}

// IsResponse reports whether the message type is a response.
func (t MessageType) IsResponse() bool {
	switch t {
	case MsgAppResp, MsgVoteResp, MsgHeartbeatResp, MsgReadIndexResp, MsgPreVoteResp:
		return true
	}
	return false
}

// voteRespType returns the response type for a vote request type.
func voteRespType(t MessageType) MessageType {
	switch t {
	case MsgVote:
		return MsgVoteResp
	case MsgPreVote:
		return MsgPreVoteResp
	}
	panic(fmt.Sprintf("not a vote message: %s", t))
}

// EntryType tells the application how to interpret Entry.Data.
type EntryType uint8

// Entry types.
const (
	EntryNormal EntryType = iota
	EntryConfChange
)

// Entry is one record in the replicated log.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// size returns an estimate of the encoded size, used for message limits.
func (e *Entry) size() uint64 { return uint64(len(e.Data)) + 24 }

// HardState is the state that must be on stable storage before a node
// sends any message that depends on it.
type HardState struct {
	Term   uint64
	Vote   uint64
	Commit uint64
}

// IsEmpty reports whether hs is the zero value.
func (hs HardState) IsEmpty() bool { return hs == HardState{} }

// ConfState is the membership of a group: voters and non-voting learners.
type ConfState struct {
	Voters   []uint64
	Learners []uint64
}

// Clone returns a deep copy.
func (cs ConfState) Clone() ConfState {
	return ConfState{
		Voters:   append([]uint64(nil), cs.Voters...),
		Learners: append([]uint64(nil), cs.Learners...),
	}
}

// Contains reports whether id is a voter or a learner.
func (cs ConfState) Contains(id uint64) bool {
	return containsID(cs.Voters, id) || containsID(cs.Learners, id)
}

// IsVoter reports whether id is a voter.
func (cs ConfState) IsVoter(id uint64) bool { return containsID(cs.Voters, id) }

// IsLearner reports whether id is a learner.
func (cs ConfState) IsLearner(id uint64) bool { return containsID(cs.Learners, id) }

// Equal reports whether two configurations have the same members.
func (cs ConfState) Equal(o ConfState) bool {
	return equalIDs(cs.Voters, o.Voters) && equalIDs(cs.Learners, o.Learners)
}

func containsID(ids []uint64, id uint64) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

func equalIDs(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	a2 := append([]uint64(nil), a...)
	b2 := append([]uint64(nil), b...)
	sortIDs(a2)
	sortIDs(b2)
	for i := range a2 {
		if a2[i] != b2[i] {
			return false
		}
	}
	return true
}

func sortIDs(ids []uint64) { sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] }) }

// SnapshotMetadata describes the log position a snapshot covers.
type SnapshotMetadata struct {
	Index     uint64
	Term      uint64
	ConfState ConfState
}

// Snapshot is a point-in-time image of the application state.
type Snapshot struct {
	Metadata SnapshotMetadata
	Data     []byte
}

// IsEmpty reports whether the snapshot carries no position.
func (s Snapshot) IsEmpty() bool { return s.Metadata.Index == 0 }

// ConfChangeType is the kind of membership change.
type ConfChangeType uint8

// Membership change kinds. Only one change may be in flight at a time.
const (
	ConfChangeAddNode ConfChangeType = iota
	ConfChangeRemoveNode
	ConfChangeAddLearner
)

func (t ConfChangeType) String() string {
	switch t {
	case ConfChangeAddNode:
		return "add-node"
	case ConfChangeRemoveNode:
		return "remove-node"
	case ConfChangeAddLearner:
		return "add-learner"
	}
	return fmt.Sprintf("confchange(%d)", uint8(t))
}

// ConfChange is a single-server membership change.
type ConfChange struct {
	Type    ConfChangeType
	NodeID  uint64
	Context []byte
}

// Marshal encodes the change.
func (cc ConfChange) Marshal() []byte {
	w := codec.NewWriter(16 + len(cc.Context))
	w.Byte(byte(cc.Type))
	w.Uvarint(cc.NodeID)
	w.Bytes(cc.Context)
	return w.Buf
}

// UnmarshalConfChange decodes a change produced by Marshal.
func UnmarshalConfChange(b []byte) (ConfChange, error) {
	r := codec.NewReader(b)
	cc := ConfChange{Type: ConfChangeType(r.Byte()), NodeID: r.Uvarint(), Context: r.Bytes()}
	return cc, r.Err()
}

// Message is the unit of communication between Raft nodes.
type Message struct {
	Type       MessageType
	To         uint64
	From       uint64
	Term       uint64
	LogTerm    uint64
	Index      uint64
	Entries    []Entry
	Commit     uint64
	Snapshot   *Snapshot
	Reject     bool
	RejectHint uint64
	Context    []byte
}

func (m Message) String() string {
	return fmt.Sprintf("%s %d->%d term=%d logterm=%d index=%d commit=%d ents=%d reject=%v hint=%d",
		m.Type, m.From, m.To, m.Term, m.LogTerm, m.Index, m.Commit, len(m.Entries), m.Reject, m.RejectHint)
}

// ReadState is returned to the application when a ReadIndex request
// completes: reads tagged with RequestCtx are safe once Index is applied.
type ReadState struct {
	Index      uint64
	RequestCtx []byte
}

// SoftState is volatile state that does not need to be persisted.
type SoftState struct {
	Lead      uint64
	RaftState StateType
}

// Errors returned by the library.
var (
	ErrProposalDropped   = errors.New("raft: proposal dropped")
	ErrStepLocalMsg      = errors.New("raft: cannot step a local message")
	ErrStepPeerNotFound  = errors.New("raft: cannot step a response from an unknown peer")
	ErrConfChangePending = errors.New("raft: a configuration change is already pending")
)

// Encoding of messages, entries, snapshots and state. These are used both by
// the network layer and by the write-ahead log.

// EncodeEntry appends e to w.
func EncodeEntry(w *codec.Writer, e *Entry) {
	w.Uvarint(e.Term)
	w.Uvarint(e.Index)
	w.Byte(byte(e.Type))
	w.Bytes(e.Data)
}

// DecodeEntry reads an entry written by EncodeEntry.
func DecodeEntry(r *codec.Reader) Entry {
	return Entry{Term: r.Uvarint(), Index: r.Uvarint(), Type: EntryType(r.Byte()), Data: r.Bytes()}
}

// EncodeHardState appends hs to w.
func EncodeHardState(w *codec.Writer, hs HardState) {
	w.Uvarint(hs.Term)
	w.Uvarint(hs.Vote)
	w.Uvarint(hs.Commit)
}

// DecodeHardState reads a HardState.
func DecodeHardState(r *codec.Reader) HardState {
	return HardState{Term: r.Uvarint(), Vote: r.Uvarint(), Commit: r.Uvarint()}
}

// EncodeConfState appends cs to w.
func EncodeConfState(w *codec.Writer, cs ConfState) {
	w.Uvarints(cs.Voters)
	w.Uvarints(cs.Learners)
}

// DecodeConfState reads a ConfState.
func DecodeConfState(r *codec.Reader) ConfState {
	return ConfState{Voters: r.Uvarints(), Learners: r.Uvarints()}
}

// EncodeSnapshot appends s to w.
func EncodeSnapshot(w *codec.Writer, s *Snapshot) {
	w.Uvarint(s.Metadata.Index)
	w.Uvarint(s.Metadata.Term)
	EncodeConfState(w, s.Metadata.ConfState)
	w.Bytes(s.Data)
}

// DecodeSnapshot reads a Snapshot.
func DecodeSnapshot(r *codec.Reader) Snapshot {
	var s Snapshot
	s.Metadata.Index = r.Uvarint()
	s.Metadata.Term = r.Uvarint()
	s.Metadata.ConfState = DecodeConfState(r)
	s.Data = r.Bytes()
	return s
}

// EncodeMessage appends m to w.
func EncodeMessage(w *codec.Writer, m *Message) {
	w.Byte(byte(m.Type))
	w.Uvarint(m.To)
	w.Uvarint(m.From)
	w.Uvarint(m.Term)
	w.Uvarint(m.LogTerm)
	w.Uvarint(m.Index)
	w.Uvarint(m.Commit)
	w.Bool(m.Reject)
	w.Uvarint(m.RejectHint)
	w.Bytes(m.Context)
	w.Uvarint(uint64(len(m.Entries)))
	for i := range m.Entries {
		EncodeEntry(w, &m.Entries[i])
	}
	if m.Snapshot != nil {
		w.Bool(true)
		EncodeSnapshot(w, m.Snapshot)
	} else {
		w.Bool(false)
	}
}

// DecodeMessage reads a Message written by EncodeMessage.
func DecodeMessage(r *codec.Reader) Message {
	var m Message
	m.Type = MessageType(r.Byte())
	m.To = r.Uvarint()
	m.From = r.Uvarint()
	m.Term = r.Uvarint()
	m.LogTerm = r.Uvarint()
	m.Index = r.Uvarint()
	m.Commit = r.Uvarint()
	m.Reject = r.Bool()
	m.RejectHint = r.Uvarint()
	m.Context = r.Bytes()
	n := r.Uvarint()
	if n > uint64(r.Len()) {
		// Each entry takes at least four bytes; this guards allocation.
		r.Fail(codec.ErrTooLarge)
		return m
	}
	if n > 0 {
		m.Entries = make([]Entry, n)
		for i := range m.Entries {
			m.Entries[i] = DecodeEntry(r)
		}
	}
	if r.Bool() {
		s := DecodeSnapshot(r)
		m.Snapshot = &s
	}
	return m
}
