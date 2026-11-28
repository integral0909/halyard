package raft

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
)

// campaignTransfer marks a vote request sent because of a leadership
// transfer. Such requests bypass the leader lease check.
var campaignTransfer = []byte("CampaignTransfer")

// Logger receives diagnostic output. The default discards everything.
type Logger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
}

type discardLogger struct{}

func (discardLogger) Debugf(string, ...any) {}
func (discardLogger) Infof(string, ...any)  {}

// Config holds the parameters of one Raft node.
type Config struct {
	// ID is the node's identity. It must not be zero.
	ID uint64
	// ElectionTick is the number of ticks a follower waits without hearing
	// from a leader before it starts an election. The actual timeout is
	// randomized in [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is the number of ticks between leader heartbeats.
	HeartbeatTick int
	// Storage is the stable log.
	Storage Storage
	// Applied is the last applied index, used on restart.
	Applied uint64
	// MaxSizePerMsg limits the bytes of entries in one append message.
	MaxSizePerMsg uint64
	// MaxCommittedSizePerReady limits the committed entries in one Ready.
	MaxCommittedSizePerReady uint64
	// MaxInflightMsgs limits the appends in flight to one follower.
	MaxInflightMsgs int
	// CheckQuorum makes a leader step down when it has not heard from a
	// quorum within an election timeout. It also enables the leader lease
	// that makes followers ignore vote requests while they hear from a
	// leader.
	CheckQuorum bool
	// PreVote runs a pre-election round so that a partitioned node does
	// not disrupt the cluster when it rejoins.
	PreVote bool
	// Rand drives election timeout randomization. A seeded source makes
	// the node fully deterministic.
	Rand *rand.Rand
	// Logger receives diagnostics; nil discards them.
	Logger Logger
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("raft: cannot use none as id")
	}
	if c.HeartbeatTick <= 0 {
		return errors.New("raft: heartbeat tick must be greater than 0")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("raft: election tick must be greater than heartbeat tick")
	}
	if c.Storage == nil {
		return errors.New("raft: storage cannot be nil")
	}
	if c.MaxInflightMsgs <= 0 {
		c.MaxInflightMsgs = 256
	}
	if c.MaxSizePerMsg == 0 {
		c.MaxSizePerMsg = 1 << 20
	}
	if c.MaxCommittedSizePerReady == 0 {
		c.MaxCommittedSizePerReady = 8 << 20
	}
	if c.Rand == nil {
		c.Rand = rand.New(rand.NewSource(int64(c.ID)))
	}
	if c.Logger == nil {
		c.Logger = discardLogger{}
	}
	return nil
}

type stepFunc func(r *raft, m Message) error

type raft struct {
	id uint64

	Term uint64
	Vote uint64

	readStates []ReadState

	raftLog *raftLog

	maxMsgSize  uint64
	maxInflight int
	prs         map[uint64]*Progress

	state StateType
	// isLearner is true when this node is a non-voting member.
	isLearner bool

	votes map[uint64]bool

	msgs []Message

	lead uint64
	// leadTransferee is the target of an ongoing leadership transfer.
	leadTransferee uint64
	// pendingConfIndex is the index of the last proposed configuration
	// change. A new change may only be proposed once the applied index
	// has reached it, so at most one change is in flight.
	pendingConfIndex uint64

	readOnly *readOnly

	electionElapsed  int
	heartbeatElapsed int

	checkQuorum bool
	preVote     bool

	heartbeatTimeout          int
	electionTimeout           int
	randomizedElectionTimeout int

	rand   *rand.Rand
	tick   func()
	step   stepFunc
	logger Logger
}

func newRaft(c *Config) *raft {
	if err := c.validate(); err != nil {
		panic(err.Error())
	}
	raftlog := newLog(c.Storage, c.MaxCommittedSizePerReady)
	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		panic(err)
	}
	r := &raft{
		id:               c.ID,
		lead:             None,
		raftLog:          raftlog,
		maxMsgSize:       c.MaxSizePerMsg,
		maxInflight:      c.MaxInflightMsgs,
		prs:              make(map[uint64]*Progress),
		electionTimeout:  c.ElectionTick,
		heartbeatTimeout: c.HeartbeatTick,
		checkQuorum:      c.CheckQuorum,
		preVote:          c.PreVote,
		readOnly:         newReadOnly(),
		rand:             c.Rand,
		logger:           c.Logger,
	}
	r.applyConfState(cs)
	if !hs.IsEmpty() {
		r.loadState(hs)
	}
	if c.Applied > 0 {
		raftlog.appliedTo(c.Applied)
	}
	r.becomeFollower(r.Term, None)
	return r
}

// applyConfState resets the progress map from a configuration.
func (r *raft) applyConfState(cs ConfState) {
	r.prs = make(map[uint64]*Progress)
	next := r.raftLog.lastIndex() + 1
	for _, id := range cs.Voters {
		r.prs[id] = newProgress(next, r.maxInflight, false)
	}
	for _, id := range cs.Learners {
		if _, ok := r.prs[id]; ok {
			continue
		}
		r.prs[id] = newProgress(next, r.maxInflight, true)
	}
	r.isLearner = false
	if pr, ok := r.prs[r.id]; ok && pr.IsLearner {
		r.isLearner = true
	}
}

func (r *raft) confState() ConfState {
	var cs ConfState
	for _, id := range r.sortedIDs() {
		if r.prs[id].IsLearner {
			cs.Learners = append(cs.Learners, id)
		} else {
			cs.Voters = append(cs.Voters, id)
		}
	}
	return cs
}

func (r *raft) hasLeader() bool { return r.lead != None }

func (r *raft) softState() *SoftState { return &SoftState{Lead: r.lead, RaftState: r.state} }

func (r *raft) hardState() HardState {
	return HardState{Term: r.Term, Vote: r.Vote, Commit: r.raftLog.committed}
}

// sortedIDs returns all member IDs in ascending order. Iterating in a fixed
// order keeps the message stream deterministic.
func (r *raft) sortedIDs() []uint64 {
	ids := make([]uint64, 0, len(r.prs))
	for id := range r.prs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (r *raft) voterIDs() []uint64 {
	var ids []uint64
	for _, id := range r.sortedIDs() {
		if !r.prs[id].IsLearner {
			ids = append(ids, id)
		}
	}
	return ids
}

func (r *raft) quorum() int { return len(r.voterIDs())/2 + 1 }

// send queues a message. It fills in From and, for most types, the term.
func (r *raft) send(m Message) {
	if m.From == None {
		m.From = r.id
	}
	switch m.Type {
	case MsgVote, MsgVoteResp, MsgPreVote, MsgPreVoteResp:
		if m.Term == 0 {
			// Vote messages carry the term of the campaign, which is
			// set explicitly by the caller.
			panic(fmt.Sprintf("term should be set when sending %s", m.Type))
		}
	default:
		if m.Term != 0 {
			panic(fmt.Sprintf("term should not be set when sending %s (was %d)", m.Type, m.Term))
		}
		// Proposals and read requests forwarded to the leader carry no
		// term: they are treated as local messages by the receiver.
		if m.Type != MsgProp && m.Type != MsgReadIndex {
			m.Term = r.Term
		}
	}
	r.msgs = append(r.msgs, m)
}

// sendAppend sends an append (or a snapshot) to a follower.
func (r *raft) sendAppend(to uint64) { r.maybeSendAppend(to, true) }

// maybeSendAppend sends an append if there is something to send or
// sendIfEmpty is set. It returns whether a message was sent.
func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool {
	pr := r.prs[to]
	if pr.IsPaused() {
		return false
	}
	m := Message{To: to}
	term, errt := r.raftLog.term(pr.Next - 1)
	ents, erre := r.raftLog.entries(pr.Next, r.maxMsgSize)
	if len(ents) == 0 && !sendIfEmpty {
		return false
	}
	if errt != nil || erre != nil {
		// The entries the follower needs are compacted: send a snapshot.
		if !pr.RecentActive {
			return false
		}
		snapshot, err := r.raftLog.snapshot()
		if err != nil {
			if err == ErrSnapshotTemporarilyUnavailable {
				return false
			}
			panic(err)
		}
		if snapshot.IsEmpty() {
			panic("need non-empty snapshot")
		}
		m.Type = MsgSnap
		m.Snapshot = &snapshot
		pr.BecomeSnapshot(snapshot.Metadata.Index)
	} else {
		m.Type = MsgApp
		m.Index = pr.Next - 1
		m.LogTerm = term
		m.Entries = ents
		m.Commit = r.raftLog.committed
		if n := len(m.Entries); n != 0 {
			switch pr.State {
			case ProgressReplicate:
				last := m.Entries[n-1].Index
				pr.OptimisticUpdate(last)
				pr.inflights.add(last)
			case ProgressProbe:
				pr.ProbeSent = true
			default:
				panic(fmt.Sprintf("%x is sending append in unhandled state %s", r.id, pr.State))
			}
		}
	}
	r.send(m)
	return true
}

func (r *raft) sendHeartbeat(to uint64, ctx []byte) {
	// The commit index sent is capped by the follower's match so that a
	// follower never learns of a commit beyond the entries it has.
	commit := min(r.prs[to].Match, r.raftLog.committed)
	r.send(Message{To: to, Type: MsgHeartbeat, Commit: commit, Context: ctx})
}

func (r *raft) bcastAppend() {
	for _, id := range r.sortedIDs() {
		if id == r.id {
			continue
		}
		r.sendAppend(id)
	}
}

func (r *raft) bcastHeartbeat() {
	r.bcastHeartbeatWithCtx(r.readOnly.lastPendingRequestCtx())
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	for _, id := range r.sortedIDs() {
		if id == r.id {
			continue
		}
		r.sendHeartbeat(id, ctx)
	}
}

// maybeCommit advances the commit index to the highest index replicated on
// a quorum of voters, subject to the current-term rule.
func (r *raft) maybeCommit() bool {
	voters := r.voterIDs()
	if len(voters) == 0 {
		return false
	}
	matches := make([]uint64, 0, len(voters))
	for _, id := range voters {
		matches = append(matches, r.prs[id].Match)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	mci := matches[r.quorum()-1]
	return r.raftLog.maybeCommit(mci, r.Term)
}

func (r *raft) reset(term uint64) {
	if r.Term != term {
		r.Term = term
		r.Vote = None
	}
	r.lead = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.resetRandomizedElectionTimeout()
	r.abortLeaderTransfer()
	r.votes = make(map[uint64]bool)
	last := r.raftLog.lastIndex()
	for id, pr := range r.prs {
		learner := pr.IsLearner
		*pr = Progress{Next: last + 1, inflights: newInflights(r.maxInflight), IsLearner: learner}
		if id == r.id {
			pr.Match = last
		}
	}
	r.pendingConfIndex = 0
	r.readOnly = newReadOnly()
}

func (r *raft) appendEntry(es ...Entry) {
	li := r.raftLog.lastIndex()
	for i := range es {
		es[i].Term = r.Term
		es[i].Index = li + 1 + uint64(i)
	}
	li = r.raftLog.append(es...)
	if pr, ok := r.prs[r.id]; ok {
		pr.MaybeUpdate(li)
	}
	r.maybeCommit()
}

func (r *raft) tickElection() {
	r.electionElapsed++
	if r.promotable() && r.pastElectionTimeout() {
		r.electionElapsed = 0
		_ = r.Step(Message{From: r.id, Type: MsgHup})
	}
}

func (r *raft) tickHeartbeat() {
	r.heartbeatElapsed++
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if r.checkQuorum {
			_ = r.Step(Message{From: r.id, Type: MsgCheckQuorum})
		}
		// A transfer that has not finished within an election timeout is
		// abandoned so that proposals are accepted again.
		if r.state == StateLeader && r.leadTransferee != None {
			r.abortLeaderTransfer()
		}
	}
	if r.state != StateLeader {
		return
	}
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		_ = r.Step(Message{From: r.id, Type: MsgBeat})
	}
}

func (r *raft) becomeFollower(term, lead uint64) {
	r.step = stepFollower
	r.reset(term)
	r.tick = r.tickElection
	r.lead = lead
	r.state = StateFollower
	r.logger.Debugf("%x became follower at term %d", r.id, r.Term)
}

func (r *raft) becomeCandidate() {
	if r.state == StateLeader {
		panic("invalid transition [leader -> candidate]")
	}
	r.step = stepCandidate
	r.reset(r.Term + 1)
	r.tick = r.tickElection
	r.Vote = r.id
	r.state = StateCandidate
	r.logger.Debugf("%x became candidate at term %d", r.id, r.Term)
}

func (r *raft) becomePreCandidate() {
	if r.state == StateLeader {
		panic("invalid transition [leader -> pre-candidate]")
	}
	// A pre-candidate does not change its term or vote.
	r.step = stepCandidate
	r.votes = make(map[uint64]bool)
	r.tick = r.tickElection
	r.lead = None
	r.state = StatePreCandidate
	r.logger.Debugf("%x became pre-candidate at term %d", r.id, r.Term)
}

func (r *raft) becomeLeader() {
	if r.state == StateFollower {
		panic("invalid transition [follower -> leader]")
	}
	r.step = stepLeader
	r.reset(r.Term)
	r.tick = r.tickHeartbeat
	r.lead = r.id
	r.state = StateLeader
	// Followers start in probe mode; the leader itself replicates.
	if pr, ok := r.prs[r.id]; ok {
		pr.BecomeReplicate()
	}
	// Conservatively treat any entry in the log as a possible pending
	// configuration change.
	r.pendingConfIndex = r.raftLog.lastIndex()
	// Append an empty entry so that entries from earlier terms can be
	// committed (they are only committed with a current-term entry).
	r.appendEntry(Entry{Data: nil})
	r.logger.Debugf("%x became leader at term %d", r.id, r.Term)
}

func (r *raft) hup(transfer bool) {
	if r.state == StateLeader {
		return
	}
	if !r.promotable() {
		return
	}
	// Refuse to campaign while unapplied configuration changes exist:
	// the node might not be a voter once they apply.
	if lo := max(r.raftLog.applied+1, r.raftLog.firstIndex()); lo <= r.raftLog.committed {
		ents, err := r.raftLog.slice(lo, r.raftLog.committed+1, noLimit)
		if err != nil && err != ErrCompacted {
			panic(err)
		}
		for i := range ents {
			if ents[i].Type == EntryConfChange {
				return
			}
		}
	}
	if r.preVote && !transfer {
		r.campaign(StatePreCandidate, nil)
	} else {
		var ctx []byte
		if transfer {
			ctx = campaignTransfer
		}
		r.campaign(StateCandidate, ctx)
	}
}

func (r *raft) campaign(state StateType, ctx []byte) {
	var term uint64
	var voteMsg MessageType
	if state == StatePreCandidate {
		r.becomePreCandidate()
		voteMsg = MsgPreVote
		// Pre-votes are requested for the term we would use.
		term = r.Term + 1
	} else {
		r.becomeCandidate()
		voteMsg = MsgVote
		term = r.Term
	}
	if _, _, res := r.poll(r.id, voteRespType(voteMsg), true); res == voteWon {
		// Single-voter group: we won immediately.
		if state == StatePreCandidate {
			r.campaign(StateCandidate, ctx)
		} else {
			r.becomeLeader()
		}
		return
	}
	for _, id := range r.voterIDs() {
		if id == r.id {
			continue
		}
		r.send(Message{Term: term, To: id, Type: voteMsg, Index: r.raftLog.lastIndex(), LogTerm: r.raftLog.lastTerm(), Context: ctx})
	}
}

type voteResult uint8

const (
	votePending voteResult = iota
	voteLost
	voteWon
)

func (r *raft) poll(id uint64, t MessageType, v bool) (granted, rejected int, result voteResult) {
	if _, ok := r.votes[id]; !ok {
		r.votes[id] = v
	}
	voters := r.voterIDs()
	for _, vid := range voters {
		if g, ok := r.votes[vid]; ok {
			if g {
				granted++
			} else {
				rejected++
			}
		}
	}
	q := r.quorum()
	switch {
	case granted >= q:
		return granted, rejected, voteWon
	case len(voters)-rejected < q:
		return granted, rejected, voteLost
	}
	return granted, rejected, votePending
}

// Step advances the state machine with a message.
func (r *raft) Step(m Message) error {
	switch {
	case m.Term == 0:
		// Local message.
	case m.Term > r.Term:
		if m.Type == MsgVote || m.Type == MsgPreVote {
			force := bytes.Equal(m.Context, campaignTransfer)
			inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
			if !force && inLease {
				// We heard from a leader recently: ignore the request so
				// a removed or partitioned node cannot disrupt us.
				return nil
			}
		}
		switch {
		case m.Type == MsgPreVote:
			// Never change our term in response to a pre-vote.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// A granted pre-vote carries the future term; we bump our
			// term when we start the real election.
		default:
			if m.Type == MsgApp || m.Type == MsgHeartbeat || m.Type == MsgSnap {
				r.becomeFollower(m.Term, m.From)
			} else {
				r.becomeFollower(m.Term, None)
			}
		}
	case m.Term < r.Term:
		if (r.checkQuorum || r.preVote) && (m.Type == MsgHeartbeat || m.Type == MsgApp) {
			// A stale leader may be cut off from the rest of the cluster.
			// Tell it about the new term so it steps down; otherwise, with
			// check-quorum or pre-vote, it could stay leader forever.
			r.send(Message{To: m.From, Type: MsgAppResp})
		} else if m.Type == MsgPreVote {
			r.send(Message{To: m.From, Term: r.Term, Type: MsgPreVoteResp, Reject: true})
		}
		return nil
	}

	switch m.Type {
	case MsgHup:
		r.hup(false)
	case MsgVote, MsgPreVote:
		canVote := r.Vote == m.From ||
			(r.Vote == None && r.lead == None) ||
			(m.Type == MsgPreVote && m.Term > r.Term)
		if canVote && r.raftLog.isUpToDate(m.Index, m.LogTerm) {
			// Respond with the term from the request: a pre-vote response
			// for a future term must not be ignored as stale.
			r.send(Message{To: m.From, Term: m.Term, Type: voteRespType(m.Type)})
			if m.Type == MsgVote {
				r.electionElapsed = 0
				r.Vote = m.From
			}
		} else {
			r.send(Message{To: m.From, Term: r.Term, Type: voteRespType(m.Type), Reject: true})
		}
	default:
		if err := r.step(r, m); err != nil {
			return err
		}
	}
	return nil
}

func stepLeader(r *raft, m Message) error {
	switch m.Type {
	case MsgBeat:
		r.bcastHeartbeat()
		return nil
	case MsgCheckQuorum:
		if !r.checkQuorumActive() {
			r.logger.Infof("%x stepped down: quorum is not active", r.id)
			r.becomeFollower(r.Term, None)
		}
		return nil
	case MsgProp:
		if len(m.Entries) == 0 {
			panic("stepped empty MsgProp")
		}
		if _, ok := r.prs[r.id]; !ok {
			// Removed from the group but not yet stepped down.
			return ErrProposalDropped
		}
		if r.leadTransferee != None {
			return ErrProposalDropped
		}
		for i := range m.Entries {
			if m.Entries[i].Type == EntryConfChange {
				if r.pendingConfIndex > r.raftLog.applied {
					return ErrConfChangePending
				}
				r.pendingConfIndex = r.raftLog.lastIndex() + uint64(i) + 1
			}
		}
		r.appendEntry(m.Entries...)
		r.bcastAppend()
		return nil
	case MsgReadIndex:
		if len(r.voterIDs()) <= 1 {
			r.respondRead(m, r.raftLog.committed)
			return nil
		}
		// The leader can only serve reads once it has committed an entry
		// in its own term; before that it does not know the true commit
		// index (Raft dissertation, section 6.4).
		if r.raftLog.zeroTermOnErrCompacted(r.raftLog.term(r.raftLog.committed)) != r.Term {
			return ErrProposalDropped
		}
		r.readOnly.addRequest(r.raftLog.committed, m)
		r.readOnly.recvAck(r.id, m.Context)
		r.bcastHeartbeatWithCtx(m.Context)
		return nil
	}

	pr := r.prs[m.From]
	if pr == nil {
		return nil
	}
	switch m.Type {
	case MsgAppResp:
		pr.RecentActive = true
		if m.Reject {
			nextProbeIdx := m.RejectHint
			if m.LogTerm > 0 {
				// The follower told us the term at its hint. Skip every
				// entry in our log with a larger term: none of them can
				// match.
				nextProbeIdx = r.raftLog.findConflictByTerm(m.RejectHint, m.LogTerm)
			}
			if pr.MaybeDecrTo(m.Index, nextProbeIdx) {
				if pr.State == ProgressReplicate {
					pr.BecomeProbe()
				}
				r.sendAppend(m.From)
			}
		} else {
			oldPaused := pr.IsPaused()
			if pr.MaybeUpdate(m.Index) {
				switch {
				case pr.State == ProgressProbe:
					pr.BecomeReplicate()
				case pr.State == ProgressSnapshot && pr.Match >= pr.PendingSnapshot:
					pr.BecomeProbe()
					pr.BecomeReplicate()
				case pr.State == ProgressReplicate:
					pr.inflights.freeLE(m.Index)
				}
				if r.maybeCommit() {
					r.bcastAppend()
				} else if oldPaused {
					r.sendAppend(m.From)
				}
				// Keep sending while there are entries and room in the
				// window.
				for r.maybeSendAppend(m.From, false) {
				}
				if m.From == r.leadTransferee && pr.Match == r.raftLog.lastIndex() {
					r.sendTimeoutNow(m.From)
				}
			}
		}
	case MsgHeartbeatResp:
		pr.RecentActive = true
		pr.ProbeSent = false
		if pr.State == ProgressReplicate && pr.inflights.full() {
			pr.inflights.freeFirstOne()
		}
		if pr.Match < r.raftLog.lastIndex() {
			r.sendAppend(m.From)
		}
		if len(m.Context) == 0 {
			return nil
		}
		acks := r.readOnly.recvAck(m.From, m.Context)
		if acks == nil {
			return nil
		}
		n := 0
		for _, id := range r.voterIDs() {
			if acks[id] {
				n++
			}
		}
		if n < r.quorum() {
			return nil
		}
		for _, rs := range r.readOnly.advance(m) {
			r.respondRead(rs.req, rs.index)
		}
	case MsgSnapStatus:
		if pr.State != ProgressSnapshot {
			return nil
		}
		if m.Reject {
			pr.PendingSnapshot = 0
		}
		pr.BecomeProbe()
		// Wait for a heartbeat response before probing again.
		pr.ProbeSent = true
	case MsgUnreachable:
		if pr.State == ProgressReplicate {
			pr.BecomeProbe()
		}
	case MsgTransferLeader:
		if pr.IsLearner {
			return nil
		}
		leadTransferee := m.From
		if r.leadTransferee != None {
			if r.leadTransferee == leadTransferee {
				return nil
			}
			r.abortLeaderTransfer()
		}
		if leadTransferee == r.id {
			return nil
		}
		// The transfer must finish within one election timeout.
		r.electionElapsed = 0
		r.leadTransferee = leadTransferee
		if pr.Match == r.raftLog.lastIndex() {
			r.sendTimeoutNow(leadTransferee)
		} else {
			r.sendAppend(leadTransferee)
		}
	}
	return nil
}

// respondRead delivers a completed read request, locally or to the
// follower that forwarded it.
func (r *raft) respondRead(req Message, index uint64) {
	if req.From == None || req.From == r.id {
		r.readStates = append(r.readStates, ReadState{Index: index, RequestCtx: req.Context})
		return
	}
	r.send(Message{To: req.From, Type: MsgReadIndexResp, Index: index, Context: req.Context})
}

// stepCandidate is shared by candidates and pre-candidates.
func stepCandidate(r *raft, m Message) error {
	var myVoteRespType MessageType
	if r.state == StatePreCandidate {
		myVoteRespType = MsgPreVoteResp
	} else {
		myVoteRespType = MsgVoteResp
	}
	switch m.Type {
	case MsgProp:
		return ErrProposalDropped
	case MsgApp:
		r.becomeFollower(m.Term, m.From)
		r.handleAppendEntries(m)
	case MsgHeartbeat:
		r.becomeFollower(m.Term, m.From)
		r.handleHeartbeat(m)
	case MsgSnap:
		r.becomeFollower(m.Term, m.From)
		r.handleSnapshot(m)
	case myVoteRespType:
		_, _, res := r.poll(m.From, m.Type, !m.Reject)
		switch res {
		case voteWon:
			if r.state == StatePreCandidate {
				r.campaign(StateCandidate, nil)
			} else {
				r.becomeLeader()
				r.bcastAppend()
			}
		case voteLost:
			// Pre-candidates and candidates both fall back to follower
			// in the current term.
			r.becomeFollower(r.Term, None)
		}
	case MsgTimeoutNow:
		// Ignored: we are already campaigning.
	case MsgReadIndex:
		return ErrProposalDropped
	}
	return nil
}

func stepFollower(r *raft, m Message) error {
	switch m.Type {
	case MsgProp:
		// halyard routes clients to the leader, so followers drop
		// proposals instead of forwarding them.
		return ErrProposalDropped
	case MsgApp:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleAppendEntries(m)
	case MsgHeartbeat:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleHeartbeat(m)
	case MsgSnap:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleSnapshot(m)
	case MsgTransferLeader:
		if r.lead == None {
			return ErrProposalDropped
		}
		m.To = r.lead
		r.send(m)
	case MsgTimeoutNow:
		// The leader asked us to start an election right away. This
		// skips pre-vote and the lease check (see campaignTransfer).
		r.hup(true)
	case MsgReadIndex:
		if r.lead == None {
			return ErrProposalDropped
		}
		m.To = r.lead
		r.send(m)
	case MsgReadIndexResp:
		r.readStates = append(r.readStates, ReadState{Index: m.Index, RequestCtx: m.Context})
	}
	return nil
}

func (r *raft) handleAppendEntries(m Message) {
	if m.Index < r.raftLog.committed {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.raftLog.committed})
		return
	}
	if mlastIndex, ok := r.raftLog.maybeAppend(m.Index, m.LogTerm, m.Commit, m.Entries...); ok {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: mlastIndex})
		return
	}
	// Reject with a hint: the largest index <= m.Index whose term is <=
	// m.LogTerm, and that term. The leader can then skip past every entry
	// that cannot match in one round trip.
	hintIndex := min(m.Index, r.raftLog.lastIndex())
	hintIndex = r.raftLog.findConflictByTerm(hintIndex, m.LogTerm)
	hintTerm, err := r.raftLog.term(hintIndex)
	if err != nil {
		panic(fmt.Sprintf("term(%d) must be valid, but got %v", hintIndex, err))
	}
	r.send(Message{To: m.From, Type: MsgAppResp, Index: m.Index, Reject: true, RejectHint: hintIndex, LogTerm: hintTerm})
}

func (r *raft) handleHeartbeat(m Message) {
	r.raftLog.commitTo(m.Commit)
	r.send(Message{To: m.From, Type: MsgHeartbeatResp, Context: m.Context})
}

func (r *raft) handleSnapshot(m Message) {
	if m.Snapshot == nil {
		return
	}
	if r.restore(*m.Snapshot) {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.raftLog.lastIndex()})
	} else {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.raftLog.committed})
	}
}

// restore installs a snapshot sent by the leader. It returns false if the
// snapshot is old or already covered by the log.
func (r *raft) restore(s Snapshot) bool {
	if s.Metadata.Index <= r.raftLog.committed {
		return false
	}
	if r.state != StateFollower {
		// Defensive: only followers accept snapshots.
		r.becomeFollower(r.Term+1, None)
		return false
	}
	// The snapshot may predate the change that added us. That is fine:
	// the change is in the log after the snapshot, and until it applies
	// we are not promotable.
	if r.raftLog.matchTerm(s.Metadata.Index, s.Metadata.Term) {
		// We already have the entries; just commit them.
		r.raftLog.commitTo(s.Metadata.Index)
		return false
	}
	r.raftLog.restore(s)
	r.applyConfState(s.Metadata.ConfState)
	for id, pr := range r.prs {
		pr.Match = 0
		pr.Next = r.raftLog.lastIndex() + 1
		if id == r.id {
			pr.Match = r.raftLog.lastIndex()
		}
	}
	return true
}

// promotable reports whether this node may become leader.
func (r *raft) promotable() bool {
	pr := r.prs[r.id]
	return pr != nil && !pr.IsLearner && !r.raftLog.hasPendingSnapshot()
}

// applyConfChange changes membership. It is called when the change entry
// is applied, so a node only acts on a change once it is committed.
func (r *raft) applyConfChange(cc ConfChange) ConfState {
	if cc.NodeID == None {
		return r.confState()
	}
	switch cc.Type {
	case ConfChangeAddNode:
		if pr, ok := r.prs[cc.NodeID]; ok {
			pr.IsLearner = false
		} else {
			r.prs[cc.NodeID] = newProgress(r.raftLog.lastIndex()+1, r.maxInflight, false)
		}
	case ConfChangeAddLearner:
		if _, ok := r.prs[cc.NodeID]; !ok {
			r.prs[cc.NodeID] = newProgress(r.raftLog.lastIndex()+1, r.maxInflight, true)
		}
	case ConfChangeRemoveNode:
		delete(r.prs, cc.NodeID)
	}
	r.isLearner = false
	if pr, ok := r.prs[r.id]; ok && pr.IsLearner {
		r.isLearner = true
	}
	if r.state == StateLeader {
		if _, ok := r.prs[r.id]; !ok || r.isLearner {
			// The leader removed itself; step down and let the rest
			// elect a new leader.
			r.becomeFollower(r.Term, None)
			return r.confState()
		}
		if r.prs[r.id] != nil {
			r.prs[r.id].Match = max(r.prs[r.id].Match, r.raftLog.lastIndex())
		}
		// The quorum may have shrunk.
		if r.maybeCommit() {
			r.bcastAppend()
		} else {
			// Make sure any newly added node hears from us.
			for _, id := range r.sortedIDs() {
				if id != r.id {
					r.maybeSendAppend(id, false)
				}
			}
		}
		if r.leadTransferee != None && r.prs[r.leadTransferee] == nil {
			r.abortLeaderTransfer()
		}
	}
	return r.confState()
}

func (r *raft) loadState(state HardState) {
	if state.Commit < r.raftLog.committed || state.Commit > r.raftLog.lastIndex() {
		panic(fmt.Sprintf("%x state.commit %d is out of range [%d, %d]", r.id, state.Commit, r.raftLog.committed, r.raftLog.lastIndex()))
	}
	r.raftLog.committed = state.Commit
	r.Term = state.Term
	r.Vote = state.Vote
}

func (r *raft) pastElectionTimeout() bool {
	return r.electionElapsed >= r.randomizedElectionTimeout
}

func (r *raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + r.rand.Intn(r.electionTimeout)
}

// checkQuorumActive reports whether a quorum of voters was heard from in
// the last election timeout, and resets the activity flags.
func (r *raft) checkQuorumActive() bool {
	act := 0
	for _, id := range r.voterIDs() {
		if id == r.id {
			act++
			continue
		}
		if r.prs[id].RecentActive {
			act++
		}
	}
	for id, pr := range r.prs {
		if id != r.id {
			pr.RecentActive = false
		}
	}
	return act >= r.quorum()
}

func (r *raft) sendTimeoutNow(to uint64) { r.send(Message{To: to, Type: MsgTimeoutNow}) }

func (r *raft) abortLeaderTransfer() { r.leadTransferee = None }
