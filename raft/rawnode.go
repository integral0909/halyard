package raft

import "errors"

// Ready lists the work the application must do after stepping the node.
//
// The application must handle a Ready in this order:
//
//  1. Write HardState, Entries and Snapshot to stable storage (with fsync
//     if MustSync is set), then add them to the Storage.
//  2. Send Messages.
//  3. Apply Snapshot (if any) and then CommittedEntries to the state
//     machine.
//  4. Call Advance.
//
// Persisting before sending is what makes votes and acknowledgements safe:
// a node never promises something that a crash could make it forget.
type Ready struct {
	// SoftState is set when the leader or role changed.
	*SoftState
	// HardState is set when term, vote or commit changed.
	HardState HardState
	// ReadStates are completed ReadIndex requests.
	ReadStates []ReadState
	// Entries must be persisted before Messages are sent.
	Entries []Entry
	// Snapshot must be persisted and applied.
	Snapshot Snapshot
	// CommittedEntries are ready to be applied.
	CommittedEntries []Entry
	// Messages are to be sent after the entries are persisted.
	Messages []Message
	// MustSync is true when the write must be fsynced before Messages are
	// sent.
	MustSync bool
}

func isHardStateEqual(a, b HardState) bool { return a == b }

// containsUpdates reports whether the Ready has anything to do.
func (rd Ready) containsUpdates() bool {
	return rd.SoftState != nil || !rd.HardState.IsEmpty() || !rd.Snapshot.IsEmpty() ||
		len(rd.Entries) > 0 || len(rd.CommittedEntries) > 0 || len(rd.Messages) > 0 || len(rd.ReadStates) != 0
}

// mustSync reports whether the write must be synced: entries and changes
// to term or vote must be durable before responding.
func mustSync(st, prevst HardState, entsnum int) bool {
	return entsnum != 0 || st.Vote != prevst.Vote || st.Term != prevst.Term
}

// RawNode is the single-threaded interface to a Raft node. It is not safe
// for concurrent use.
type RawNode struct {
	raft       *raft
	prevSoftSt *SoftState
	prevHardSt HardState
}

// NewRawNode creates a node from the configuration. The storage decides
// whether this is a fresh node or a restart.
func NewRawNode(c *Config) (*RawNode, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	r := newRaft(c)
	rn := &RawNode{raft: r}
	rn.prevSoftSt = r.softState()
	rn.prevHardSt = r.hardState()
	return rn, nil
}

// Tick advances the logical clock by one tick.
func (rn *RawNode) Tick() { rn.raft.tick() }

// Campaign makes the node start an election now.
func (rn *RawNode) Campaign() error {
	return rn.raft.Step(Message{Type: MsgHup})
}

// Propose appends data to the log. It fails with ErrProposalDropped unless
// this node is the leader.
func (rn *RawNode) Propose(data []byte) error {
	return rn.raft.Step(Message{Type: MsgProp, From: rn.raft.id, Entries: []Entry{{Data: data}}})
}

// ProposeConfChange proposes a membership change.
func (rn *RawNode) ProposeConfChange(cc ConfChange) error {
	return rn.raft.Step(Message{Type: MsgProp, Entries: []Entry{{Type: EntryConfChange, Data: cc.Marshal()}}})
}

// ApplyConfChange applies a committed membership change and returns the
// new configuration.
func (rn *RawNode) ApplyConfChange(cc ConfChange) *ConfState {
	cs := rn.raft.applyConfChange(cc)
	return &cs
}

// Step feeds a message received from the network.
func (rn *RawNode) Step(m Message) error {
	if m.Type.IsLocal() {
		return ErrStepLocalMsg
	}
	if pr := rn.raft.prs[m.From]; pr != nil || !m.Type.IsResponse() {
		return rn.raft.Step(m)
	}
	return ErrStepPeerNotFound
}

// Ready returns the pending work. Call Advance once it is handled.
func (rn *RawNode) Ready() Ready {
	r := rn.raft
	rd := Ready{
		Entries:          r.raftLog.unstableEntries(),
		CommittedEntries: r.raftLog.nextEnts(),
		Messages:         r.msgs,
	}
	if softSt := r.softState(); *softSt != *rn.prevSoftSt {
		rd.SoftState = softSt
	}
	if hardSt := r.hardState(); !isHardStateEqual(hardSt, rn.prevHardSt) {
		rd.HardState = hardSt
	}
	if r.raftLog.unstable.snapshot != nil {
		rd.Snapshot = *r.raftLog.unstable.snapshot
	}
	if len(r.readStates) != 0 {
		rd.ReadStates = r.readStates
	}
	rd.MustSync = mustSync(r.hardState(), rn.prevHardSt, len(rd.Entries)) || !rd.Snapshot.IsEmpty()
	// Messages are handed over; the node starts a fresh outbox.
	r.msgs = nil
	r.readStates = nil
	return rd
}

// HasReady reports whether Ready would return any work.
func (rn *RawNode) HasReady() bool {
	r := rn.raft
	if !r.softState().equal(rn.prevSoftSt) {
		return true
	}
	if hardSt := r.hardState(); !hardSt.IsEmpty() && !isHardStateEqual(hardSt, rn.prevHardSt) {
		return true
	}
	if r.raftLog.hasPendingSnapshot() {
		return true
	}
	if len(r.msgs) > 0 || len(r.raftLog.unstableEntries()) > 0 || r.raftLog.hasNextEnts() {
		return true
	}
	return len(r.readStates) != 0
}

func (s *SoftState) equal(o *SoftState) bool { return *s == *o }

// Advance tells the node that the Ready was handled.
func (rn *RawNode) Advance(rd Ready) {
	if rd.SoftState != nil {
		rn.prevSoftSt = rd.SoftState
	}
	if !rd.HardState.IsEmpty() {
		rn.prevHardSt = rd.HardState
	}
	if n := len(rd.CommittedEntries); n > 0 {
		rn.raft.raftLog.appliedTo(rd.CommittedEntries[n-1].Index)
	}
	if n := len(rd.Entries); n > 0 {
		e := rd.Entries[n-1]
		rn.raft.raftLog.stableTo(e.Index, e.Term)
	}
	if !rd.Snapshot.IsEmpty() {
		rn.raft.raftLog.appliedTo(max(rn.raft.raftLog.applied, rd.Snapshot.Metadata.Index))
		rn.raft.raftLog.stableSnapTo(rd.Snapshot.Metadata.Index)
	}
}

// ReportUnreachable tells the leader that a follower could not be reached.
func (rn *RawNode) ReportUnreachable(id uint64) {
	_ = rn.raft.Step(Message{Type: MsgUnreachable, From: id})
}

// ReportSnapshot tells the leader whether a snapshot was delivered.
func (rn *RawNode) ReportSnapshot(id uint64, failed bool) {
	_ = rn.raft.Step(Message{Type: MsgSnapStatus, From: id, Reject: failed})
}

// TransferLeadership asks the leader to hand leadership to transferee.
func (rn *RawNode) TransferLeadership(transferee uint64) {
	_ = rn.raft.Step(Message{Type: MsgTransferLeader, From: transferee})
}

// ReadIndex requests a linearizable read point. When it completes, a
// ReadState with the same context appears in a later Ready.
func (rn *RawNode) ReadIndex(rctx []byte) error {
	if len(rctx) == 0 {
		return errors.New("raft: read index context must not be empty")
	}
	return rn.raft.Step(Message{Type: MsgReadIndex, Context: rctx})
}

// Status is a snapshot of the node's state for monitoring.
type Status struct {
	ID             uint64
	HardState      HardState
	SoftState      SoftState
	Applied        uint64
	LastIndex      uint64
	FirstIndex     uint64
	LeadTransferee uint64
	Config         ConfState
	// Progress is only filled in on the leader.
	Progress map[uint64]Progress
}

// Status returns the current status.
func (rn *RawNode) Status() Status {
	r := rn.raft
	s := Status{
		ID:             r.id,
		HardState:      r.hardState(),
		SoftState:      *r.softState(),
		Applied:        r.raftLog.applied,
		LastIndex:      r.raftLog.lastIndex(),
		FirstIndex:     r.raftLog.firstIndex(),
		LeadTransferee: r.leadTransferee,
		Config:         r.confState(),
	}
	if r.state == StateLeader {
		s.Progress = make(map[uint64]Progress, len(r.prs))
		for id, pr := range r.prs {
			p := *pr
			p.inflights = nil
			s.Progress[id] = p
		}
	}
	return s
}

// BasicStatus returns leader, term and role without copying progress.
func (rn *RawNode) BasicStatus() (lead, term uint64, state StateType) {
	return rn.raft.lead, rn.raft.Term, rn.raft.state
}

// HasPendingConfChange reports whether a configuration change has been
// proposed but not applied yet.
func (rn *RawNode) HasPendingConfChange() bool {
	return rn.raft.pendingConfIndex > rn.raft.raftLog.applied
}
