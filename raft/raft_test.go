package raft

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"

	"github.com/integral0909/halyard/internal/codec"
)

func TestLeaderElection(t *testing.T) {
	for _, preVote := range []bool{false, true} {
		t.Run(fmt.Sprintf("prevote=%v", preVote), func(t *testing.T) {
			nw := newNetwork(t, 3, func(c *Config) { c.PreVote = preVote })
			nw.elect(1)
			if s := nw.peers[1].state; s != StateLeader {
				t.Fatalf("state = %s, want leader", s)
			}
			if term := nw.peers[1].Term; term != 1 {
				t.Fatalf("term = %d, want 1", term)
			}
			for id := uint64(2); id <= 3; id++ {
				if nw.peers[id].lead != 1 {
					t.Fatalf("node %d lead = %d, want 1", id, nw.peers[id].lead)
				}
			}
		})
	}
}

func TestElectionNeedsQuorum(t *testing.T) {
	for _, preVote := range []bool{false, true} {
		nw := newNetwork(t, 5, func(c *Config) { c.PreVote = preVote })
		nw.isolate(4)
		nw.isolate(5)
		nw.cut(1, 3)
		nw.elect(1)
		// Node 1 can only reach node 2: two votes out of five.
		if nw.peers[1].state == StateLeader {
			t.Fatalf("prevote=%v: won election without a quorum", preVote)
		}
	}
}

func TestSingleNodeElectionAndCommit(t *testing.T) {
	nw := newNetwork(t, 1, nil)
	nw.elect(1)
	nw.propose(1, "a")
	nw.propose(1, "b")
	r := nw.peers[1]
	if r.state != StateLeader {
		t.Fatalf("not leader")
	}
	if r.raftLog.committed != 3 {
		t.Fatalf("committed = %d, want 3", r.raftLog.committed)
	}
}

func TestLeaderCycle(t *testing.T) {
	for _, preVote := range []bool{false, true} {
		nw := newNetwork(t, 3, func(c *Config) { c.PreVote = preVote })
		for campaigner := uint64(1); campaigner <= 3; campaigner++ {
			nw.elect(campaigner)
			for id, p := range nw.peers {
				if id == campaigner && p.state != StateLeader {
					t.Fatalf("prevote=%v: campaigner %d state = %s", preVote, id, p.state)
				}
				if id != campaigner && p.state != StateFollower {
					t.Fatalf("prevote=%v: node %d state = %s", preVote, id, p.state)
				}
			}
		}
	}
}

// TestVoteRules covers the RequestVote receiver rules of Figure 2: grant
// at most one vote per term and only to candidates whose log is at least
// as up to date.
func TestVoteRules(t *testing.T) {
	tests := []struct {
		logTerms    []uint64
		vote        uint64
		candIndex   uint64
		candLogTerm uint64
		wantReject  bool
		description string
	}{
		{nil, None, 0, 0, false, "empty logs"},
		{[]uint64{1, 1}, None, 1, 1, true, "candidate log shorter, same term"},
		{[]uint64{1, 1}, None, 2, 1, false, "candidate log same"},
		{[]uint64{1, 1}, None, 1, 2, false, "candidate last term higher"},
		{[]uint64{1, 2}, None, 5, 1, true, "candidate last term lower"},
		{[]uint64{1}, 3, 1, 1, true, "already voted for someone else"},
		{[]uint64{1}, 2, 1, 1, false, "already voted for this candidate"},
	}
	for _, tt := range tests {
		r := nodeWithLog(1, []uint64{1, 2, 3}, tt.logTerms...)
		r.Vote = tt.vote
		term := r.Term + 1
		if tt.vote != None {
			term = r.Term
		}
		_ = r.Step(Message{From: 2, To: 1, Type: MsgVote, Term: term, Index: tt.candIndex, LogTerm: tt.candLogTerm})
		msgs := r.readMessages()
		if len(msgs) != 1 || msgs[0].Type != MsgVoteResp {
			t.Fatalf("%s: msgs = %v", tt.description, msgs)
		}
		if msgs[0].Reject != tt.wantReject {
			t.Errorf("%s: reject = %v, want %v", tt.description, msgs[0].Reject, tt.wantReject)
		}
	}
}

// TestHandleMsgApp covers the AppendEntries receiver rules of Figure 2.
func TestHandleMsgApp(t *testing.T) {
	tests := []struct {
		m       Message
		wIndex  uint64
		wCommit uint64
		wReject bool
	}{
		// Rule 2: reject if the log has no entry at prevLogIndex with
		// prevLogTerm.
		{Message{Type: MsgApp, Term: 2, LogTerm: 3, Index: 2, Commit: 3}, 2, 0, true},
		{Message{Type: MsgApp, Term: 2, LogTerm: 3, Index: 3, Commit: 3}, 2, 0, true},
		// Matching prefix: append and commit.
		{Message{Type: MsgApp, Term: 2, LogTerm: 1, Index: 1, Commit: 1}, 2, 1, false},
		{Message{Type: MsgApp, Term: 2, LogTerm: 0, Index: 0, Commit: 1, Entries: []Entry{{Index: 1, Term: 2}}}, 1, 1, false},
		{Message{Type: MsgApp, Term: 2, LogTerm: 2, Index: 2, Commit: 3, Entries: []Entry{{Index: 3, Term: 2}, {Index: 4, Term: 2}}}, 4, 3, false},
		{Message{Type: MsgApp, Term: 2, LogTerm: 2, Index: 2, Commit: 4, Entries: []Entry{{Index: 3, Term: 2}}}, 3, 3, false},
		{Message{Type: MsgApp, Term: 2, LogTerm: 1, Index: 1, Commit: 4, Entries: []Entry{{Index: 2, Term: 2}}}, 2, 2, false},
		// Rule 5: commit = min(leaderCommit, index of last new entry).
		{Message{Type: MsgApp, Term: 1, LogTerm: 1, Index: 1, Commit: 3}, 2, 1, false},
		{Message{Type: MsgApp, Term: 1, LogTerm: 1, Index: 1, Commit: 3, Entries: []Entry{{Index: 2, Term: 2}}}, 2, 2, false},
		{Message{Type: MsgApp, Term: 2, LogTerm: 2, Index: 2, Commit: 3}, 2, 2, false},
		{Message{Type: MsgApp, Term: 2, LogTerm: 2, Index: 2, Commit: 4}, 2, 2, false},
	}
	for i, tt := range tests {
		r := nodeWithLog(1, []uint64{1}, 1, 2)
		r.becomeFollower(2, None)
		r.handleAppendEntries(tt.m)
		if r.raftLog.lastIndex() != tt.wIndex {
			t.Errorf("#%d: lastIndex = %d, want %d", i, r.raftLog.lastIndex(), tt.wIndex)
		}
		if r.raftLog.committed != tt.wCommit {
			t.Errorf("#%d: committed = %d, want %d", i, r.raftLog.committed, tt.wCommit)
		}
		msgs := r.readMessages()
		if len(msgs) != 1 || msgs[0].Reject != tt.wReject {
			t.Errorf("#%d: msgs = %v, want reject %v", i, msgs, tt.wReject)
		}
	}
}

// TestConflictTruncation checks rule 3 of Figure 2: an existing entry that
// conflicts with a new one is deleted along with all that follow it.
func TestConflictTruncation(t *testing.T) {
	r := nodeWithLog(1, []uint64{1, 2}, 1, 1, 1, 1)
	r.becomeFollower(2, 2)
	r.handleAppendEntries(Message{Type: MsgApp, From: 2, Term: 2, Index: 2, LogTerm: 1, Entries: []Entry{{Index: 3, Term: 2}}})
	if li := r.raftLog.lastIndex(); li != 3 {
		t.Fatalf("lastIndex = %d, want 3", li)
	}
	if term := mustTerm(r.raftLog.term(3)); term != 2 {
		t.Fatalf("term(3) = %d, want 2", term)
	}
}

func TestLogReplication(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	nw.propose(1, "somedata")
	nw.elect(2)
	nw.propose(2, "other")
	for id, p := range nw.peers {
		if p.raftLog.committed != 4 {
			t.Fatalf("node %d committed = %d, want 4", id, p.raftLog.committed)
		}
		var data []string
		for _, e := range p.raftLog.allEntries() {
			if len(e.Data) > 0 {
				data = append(data, string(e.Data))
			}
		}
		if fmt.Sprint(data) != "[somedata other]" {
			t.Fatalf("node %d data = %v", id, data)
		}
	}
}

func TestDuelingCandidates(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.cut(1, 3)
	nw.elect(1)
	nw.elect(3)
	if nw.peers[1].state != StateLeader {
		t.Fatalf("node 1 state = %s, want leader", nw.peers[1].state)
	}
	// Node 3 lost: node 2 already voted for node 1 in term 1.
	if nw.peers[3].state != StateCandidate {
		t.Fatalf("node 3 state = %s, want candidate", nw.peers[3].state)
	}
	nw.recover()
	// Node 3 campaigns at term 2 but its log is behind; node 1 steps down.
	nw.elect(3)
	if nw.peers[3].state != StateFollower {
		t.Fatalf("node 3 state = %s, want follower", nw.peers[3].state)
	}
	if nw.peers[1].state != StateFollower {
		t.Fatalf("node 1 state = %s, want follower", nw.peers[1].state)
	}
	for id, p := range nw.peers {
		if p.Term != 2 {
			t.Fatalf("node %d term = %d, want 2", id, p.Term)
		}
	}
}

func TestOldMessagesIgnored(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	nw.elect(2)
	nw.elect(1)
	// A stale append from the term-2 leader must not change anything.
	nw.send(Message{Type: MsgApp, From: 2, To: 1, Term: 2, Entries: []Entry{{Index: 3, Term: 2, Data: []byte("stale")}}})
	nw.propose(1, "fresh")
	for _, e := range nw.peers[1].raftLog.allEntries() {
		if string(e.Data) == "stale" {
			t.Fatalf("stale entry was accepted")
		}
	}
	if c := nw.peers[1].raftLog.committed; c != 4 {
		t.Fatalf("committed = %d, want 4", c)
	}
}

func TestProposalDroppedWithoutLeader(t *testing.T) {
	r := newTestRaft(1, 10, 1, newStorageWithVoters(1, 2, 3))
	if err := r.Step(Message{From: 1, To: 1, Type: MsgProp, Entries: []Entry{{Data: []byte("x")}}}); err != ErrProposalDropped {
		t.Fatalf("err = %v, want ErrProposalDropped", err)
	}
}

func TestCommitNeedsQuorum(t *testing.T) {
	nw := newNetwork(t, 5, nil)
	nw.elect(1)
	nw.isolate(3)
	nw.isolate(4)
	nw.isolate(5)
	nw.propose(1, "x")
	if c := nw.peers[1].raftLog.committed; c != 1 {
		t.Fatalf("committed = %d with 2 of 5 replicas, want 1", c)
	}
	nw.recover()
	nw.send(Message{From: 1, To: 1, Type: MsgBeat})
	if c := nw.peers[1].raftLog.committed; c != 2 {
		t.Fatalf("committed = %d after recovery, want 2", c)
	}
}

// figure8Setup builds the state of Figure 8 (b)-(c) in the Raft paper with
// five nodes:
//
//	S1, S2: [1:t1, 2:t1]        S1 leader in term 3, appended 3:t3
//	S3:     [1:t1, 2:t1]        (received index 2 from S1 in term 3)
//	S4:     [1:t1]
//	S5:     [1:t1, 2:t2]        (was leader in term 2, isolated)
//
// Index 2 is stored on a majority (S1, S2, S3) but is from an old term.
func figure8Setup(t *testing.T) *network {
	nw := newNetwork(t, 5, nil)
	nw.elect(1) // term 1, index 1
	nw.cut(1, 3)
	nw.cut(1, 4)
	nw.cut(1, 5)
	nw.propose(1, "a") // index 2 term 1 on S1, S2 only

	nw.recover()
	nw.isolate(1)
	nw.peers[1].becomeFollower(nw.peers[1].Term, None) // S1 crashes
	nw.cut(5, 2)
	nw.ignore(MsgApp)
	nw.elect(5) // S3, S4 vote: S5 leader in term 2 with 2:t2 locally
	if nw.peers[5].state != StateLeader || nw.peers[5].Term != 2 {
		t.Fatalf("S5 should lead term 2, state=%s term=%d", nw.peers[5].state, nw.peers[5].Term)
	}

	nw.recover()
	nw.isolate(5)
	nw.peers[5].becomeFollower(nw.peers[5].Term, None) // S5 crashes
	// S1 may only send index 2 (term 1) to S3 and nothing to S4: S1's
	// own term-3 entry reaches S2 only.
	nw.msgHook = func(m *Message) bool {
		if m.From == 1 && m.Type == MsgApp && (m.To == 3 || m.To == 4) {
			if m.To == 4 {
				return false
			}
			var keep []Entry
			for _, e := range m.Entries {
				if e.Term < 3 {
					keep = append(keep, e)
				}
			}
			m.Entries = keep
		}
		return true
	}
	nw.elect(1) // term 2: loses (S3, S4 voted for S5)
	nw.elect(1) // term 3: wins with S2, S3, S4
	if nw.peers[1].state != StateLeader || nw.peers[1].Term != 3 {
		t.Fatalf("S1 should lead term 3, state=%s term=%d", nw.peers[1].state, nw.peers[1].Term)
	}
	return nw
}

// TestFigure8 checks that a leader does not commit an entry from an
// earlier term just because it is stored on a majority.
func TestFigure8(t *testing.T) {
	t.Run("old-term entry on majority is not committed", func(t *testing.T) {
		nw := figure8Setup(t)
		if term := mustTerm(nw.peers[3].raftLog.term(2)); term != 1 {
			t.Fatalf("S3 term(2) = %d, want 1", term)
		}
		if c := nw.peers[1].raftLog.committed; c != 1 {
			t.Fatalf("S1 committed = %d, want 1: index 2 is from term 1", c)
		}
		// Show why: S5 can still win and overwrite index 2 on S3.
		nw.msgHook = nil
		nw.recover()
		nw.isolate(1)
		nw.peers[1].becomeFollower(nw.peers[1].Term, None)
		nw.elect(5) // term 3: S2,S3,S4 already voted in term 3, rejects
		nw.elect(5) // term 4: S3, S4 grant (S5's last term 2 > 1)
		if nw.peers[5].state != StateLeader {
			t.Fatalf("S5 should be able to win, state=%s", nw.peers[5].state)
		}
		if term := mustTerm(nw.peers[3].raftLog.term(2)); term != 2 {
			t.Fatalf("S3 term(2) = %d, want 2 (overwritten by S5)", term)
		}
	})
	t.Run("current-term entry commits the old one", func(t *testing.T) {
		nw := figure8Setup(t)
		nw.msgHook = nil
		nw.send(Message{From: 1, To: 1, Type: MsgBeat})
		if c := nw.peers[1].raftLog.committed; c != 3 {
			t.Fatalf("S1 committed = %d, want 3", c)
		}
		// Now S5 can no longer win: a majority has a term-3 entry.
		nw.recover()
		nw.isolate(1)
		nw.peers[1].becomeFollower(nw.peers[1].Term, None)
		for i := 0; i < 3; i++ {
			nw.elect(5)
		}
		if nw.peers[5].state == StateLeader {
			t.Fatalf("S5 won although a majority has newer entries")
		}
	})
}

// TestFastLogRejection checks that a follower whose log diverges over many
// entries is repaired in a few round trips rather than one entry at a time.
func TestFastLogRejection(t *testing.T) {
	// Leader log: terms 1,1,1,4,4,4,4  (7 entries), term 5.
	// Follower log: terms 1,1,1,2,2,2,3,3,3,3,3 (11 entries).
	leader := nodeWithLog(1, []uint64{1, 2}, 1, 1, 1, 4, 4, 4, 4)
	follower := nodeWithLog(2, []uint64{1, 2}, 1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3)
	leader.Term = 4
	leader.becomeCandidate()
	leader.becomeLeader()
	follower.becomeFollower(5, 1)
	nw := newNetworkFrom(t, leader, follower)
	rejects := 0
	nw.msgHook = func(m *Message) bool {
		if m.Type == MsgAppResp && m.Reject {
			rejects++
		}
		return true
	}
	nw.send(Message{From: 1, To: 1, Type: MsgBeat})
	if rejects > 2 {
		t.Fatalf("took %d rejections, want at most 2", rejects)
	}
	if follower.raftLog.lastIndex() != leader.raftLog.lastIndex() {
		t.Fatalf("follower lastIndex %d != leader %d", follower.raftLog.lastIndex(), leader.raftLog.lastIndex())
	}
	for i := uint64(1); i <= leader.raftLog.lastIndex(); i++ {
		if mustTerm(leader.raftLog.term(i)) != mustTerm(follower.raftLog.term(i)) {
			t.Fatalf("logs differ at %d", i)
		}
	}
}

func TestFindConflictByTerm(t *testing.T) {
	// Log terms: index 1..6 = 1,1,2,2,4,4
	l := nodeWithLog(1, []uint64{1}, 1, 1, 2, 2, 4, 4).raftLog
	tests := []struct{ index, term, want uint64 }{
		{6, 4, 6},
		{6, 3, 4},
		{6, 2, 4},
		{6, 1, 2},
		{6, 0, 0},
		{3, 1, 2},
		{10, 3, 10},
	}
	for _, tt := range tests {
		if got := l.findConflictByTerm(tt.index, tt.term); got != tt.want {
			t.Errorf("findConflictByTerm(%d,%d) = %d, want %d", tt.index, tt.term, got, tt.want)
		}
	}
}

// TestPreVoteNoDisruption checks that a partitioned node rejoining the
// cluster does not force the leader to step down when pre-vote is on.
func TestPreVoteNoDisruption(t *testing.T) {
	nw := newNetwork(t, 3, func(c *Config) { c.PreVote = true })
	nw.elect(1)
	nw.isolate(3)
	nw.propose(1, "x")
	// Node 3 times out repeatedly while partitioned.
	for i := 0; i < 5; i++ {
		nw.elect(3)
	}
	if nw.peers[3].Term != 1 {
		t.Fatalf("partitioned pre-candidate bumped its term to %d", nw.peers[3].Term)
	}
	nw.recover()
	nw.elect(3)
	if nw.peers[1].state != StateLeader || nw.peers[1].Term != 1 {
		t.Fatalf("leader disrupted: state=%s term=%d", nw.peers[1].state, nw.peers[1].Term)
	}
}

func TestWithoutPreVoteRejoinDisrupts(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	nw.isolate(3)
	nw.elect(3)
	nw.elect(3)
	if nw.peers[3].Term != 3 {
		t.Fatalf("term = %d, want 3", nw.peers[3].Term)
	}
	nw.recover()
	nw.elect(3)
	// Node 3's vote requests carry a higher term and force the leader to
	// step down.
	if nw.peers[1].state == StateLeader && nw.peers[1].Term == 1 {
		t.Fatalf("expected the old leader to be disrupted")
	}
}

func TestCheckQuorumStepDown(t *testing.T) {
	nw := newNetwork(t, 3, func(c *Config) { c.CheckQuorum = true })
	nw.elect(1)
	nw.isolate(1)
	for i := 0; i < 2*10+1; i++ {
		nw.peers[1].tick()
		nw.peers[1].readMessages()
	}
	if nw.peers[1].state != StateFollower {
		t.Fatalf("isolated leader state = %s, want follower", nw.peers[1].state)
	}
}

// TestLeaderLease checks that with check-quorum, a follower that has heard
// from the leader recently ignores vote requests from other nodes.
func TestLeaderLease(t *testing.T) {
	nw := newNetwork(t, 3, func(c *Config) { c.CheckQuorum = true })
	nw.elect(1)
	// Node 3 campaigns while node 2 is within its lease.
	nw.peers[3].becomeCandidate()
	msgs := []Message{}
	for _, m := range []uint64{1, 2} {
		msgs = append(msgs, Message{From: 3, To: m, Type: MsgVote, Term: nw.peers[3].Term,
			Index: nw.peers[3].raftLog.lastIndex(), LogTerm: nw.peers[3].raftLog.lastTerm()})
	}
	nw.send(msgs...)
	if nw.peers[1].state != StateLeader || nw.peers[1].Term != 1 {
		t.Fatalf("leader disrupted despite lease: state=%s term=%d", nw.peers[1].state, nw.peers[1].Term)
	}
}

func TestLeaderTransfer(t *testing.T) {
	nw := newNetwork(t, 3, func(c *Config) { c.CheckQuorum = true; c.PreVote = true })
	nw.elect(1)
	nw.propose(1, "x")
	nw.send(Message{From: 2, To: 1, Type: MsgTransferLeader})
	if nw.peers[2].state != StateLeader {
		t.Fatalf("node 2 state = %s, want leader", nw.peers[2].state)
	}
	if nw.peers[1].state != StateFollower || nw.peers[1].lead != 2 {
		t.Fatalf("node 1 state = %s lead = %d", nw.peers[1].state, nw.peers[1].lead)
	}
}

func TestLeaderTransferToSlowFollower(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	nw.isolate(3)
	nw.propose(1, "x")
	nw.propose(1, "y")
	nw.recover()
	// Node 3 is behind; the leader first catches it up, then hands off.
	nw.send(Message{From: 3, To: 1, Type: MsgTransferLeader})
	if nw.peers[3].state != StateLeader {
		t.Fatalf("node 3 state = %s, want leader", nw.peers[3].state)
	}
}

func TestLeaderTransferBlocksProposals(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	nw.isolate(3)
	nw.send(Message{From: 3, To: 1, Type: MsgTransferLeader})
	if nw.peers[1].leadTransferee != 3 {
		t.Fatalf("leadTransferee = %d, want 3", nw.peers[1].leadTransferee)
	}
	err := nw.peers[1].Step(Message{From: 1, To: 1, Type: MsgProp, Entries: []Entry{{Data: []byte("z")}}})
	if err != ErrProposalDropped {
		t.Fatalf("err = %v, want ErrProposalDropped during transfer", err)
	}
	// The transfer is abandoned after an election timeout.
	for i := 0; i < 10; i++ {
		nw.peers[1].tick()
	}
	if nw.peers[1].leadTransferee != None {
		t.Fatalf("transfer not aborted")
	}
}

func TestReadIndex(t *testing.T) {
	nw := newNetwork(t, 3, func(c *Config) { c.CheckQuorum = true })
	nw.elect(1)
	nw.propose(1, "x")
	// On the leader.
	nw.send(Message{From: 1, To: 1, Type: MsgReadIndex, Context: []byte("ctx1")})
	rs := nw.peers[1].readStates
	if len(rs) != 1 || rs[0].Index != 2 || !bytes.Equal(rs[0].RequestCtx, []byte("ctx1")) {
		t.Fatalf("leader readStates = %v", rs)
	}
	// Forwarded from a follower.
	nw.send(Message{From: 2, To: 2, Type: MsgReadIndex, Context: []byte("ctx2")})
	rs = nw.peers[2].readStates
	if len(rs) != 1 || rs[0].Index != 2 || !bytes.Equal(rs[0].RequestCtx, []byte("ctx2")) {
		t.Fatalf("follower readStates = %v", rs)
	}
}

func TestReadIndexNeedsQuorum(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	nw.isolate(1)
	nw.send(Message{From: 1, To: 1, Type: MsgReadIndex, Context: []byte("c")})
	if len(nw.peers[1].readStates) != 0 {
		t.Fatalf("isolated leader served a read: %v", nw.peers[1].readStates)
	}
}

func TestReadIndexBeforeCurrentTermCommit(t *testing.T) {
	r := newTestRaft(1, 10, 1, newStorageWithVoters(1, 2, 3))
	r.becomeCandidate()
	r.becomeLeader()
	// The term's empty entry is not committed yet.
	err := r.Step(Message{From: 1, To: 1, Type: MsgReadIndex, Context: []byte("c")})
	if err != ErrProposalDropped {
		t.Fatalf("err = %v, want ErrProposalDropped", err)
	}
}

func TestSnapshotToLaggingFollower(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	nw.isolate(3)
	for i := 0; i < 10; i++ {
		nw.propose(1, fmt.Sprintf("v%d", i))
	}
	// Persist and compact the leader's log.
	leader := nw.peers[1]
	st := nw.storage[1]
	if err := st.Append(leader.raftLog.unstableEntries()); err != nil {
		t.Fatal(err)
	}
	leader.raftLog.stableTo(leader.raftLog.lastIndex(), leader.raftLog.lastTerm())
	leader.raftLog.appliedTo(leader.raftLog.committed)
	cs := leader.confState()
	if _, err := st.CreateSnapshot(8, &cs, []byte("state@8")); err != nil {
		t.Fatal(err)
	}
	if err := st.Compact(8); err != nil {
		t.Fatal(err)
	}
	nw.recover()
	nw.send(Message{From: 1, To: 1, Type: MsgBeat})
	f := nw.peers[3]
	if !f.raftLog.hasPendingSnapshot() {
		t.Fatalf("follower did not receive a snapshot")
	}
	if f.raftLog.committed < 8 {
		t.Fatalf("follower committed = %d, want >= 8", f.raftLog.committed)
	}
	if f.raftLog.lastIndex() != leader.raftLog.lastIndex() {
		t.Fatalf("follower lastIndex %d, leader %d", f.raftLog.lastIndex(), leader.raftLog.lastIndex())
	}
}

func TestRestoreIgnoresOldSnapshot(t *testing.T) {
	r := nodeWithLog(1, []uint64{1, 2}, 1, 1, 1)
	r.raftLog.commitTo(3)
	s := Snapshot{Metadata: SnapshotMetadata{Index: 2, Term: 1, ConfState: ConfState{Voters: []uint64{1, 2}}}}
	if r.restore(s) {
		t.Fatalf("restored a snapshot older than the commit index")
	}
}

func TestMembershipAddNode(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	// Add a fourth node as a learner, then promote it.
	st4 := NewMemoryStorage()
	n4 := newTestRaft(4, 10, 1, st4)
	nw.peers[4] = n4
	leader := nw.peers[1]
	if err := leader.Step(Message{From: 1, Type: MsgProp, Entries: []Entry{{Type: EntryConfChange, Data: ConfChange{Type: ConfChangeAddLearner, NodeID: 4}.Marshal()}}}); err != nil {
		t.Fatal(err)
	}
	// A second change is refused while the first is pending.
	err := leader.Step(Message{From: 1, Type: MsgProp, Entries: []Entry{{Type: EntryConfChange, Data: ConfChange{Type: ConfChangeAddNode, NodeID: 4}.Marshal()}}})
	if err != ErrConfChangePending {
		t.Fatalf("err = %v, want ErrConfChangePending", err)
	}
	nw.send(leader.readMessages()...)
	applyAll := func() {
		for _, id := range []uint64{1, 2, 3, 4} {
			p := nw.peers[id]
			for _, e := range p.raftLog.nextEnts() {
				if e.Type == EntryConfChange {
					cc, _ := UnmarshalConfChange(e.Data)
					p.applyConfChange(cc)
				}
				p.raftLog.appliedTo(e.Index)
			}
		}
	}
	applyAll()
	if !leader.prs[4].IsLearner {
		t.Fatalf("node 4 should be a learner")
	}
	nw.send(Message{From: 1, To: 1, Type: MsgBeat})
	if n4.raftLog.lastIndex() != leader.raftLog.lastIndex() {
		t.Fatalf("learner did not catch up: %d vs %d", n4.raftLog.lastIndex(), leader.raftLog.lastIndex())
	}
	// A learner never campaigns.
	nw.elect(4)
	if n4.state == StateCandidate || n4.state == StateLeader {
		t.Fatalf("learner campaigned")
	}
	if err := leader.Step(Message{From: 1, Type: MsgProp, Entries: []Entry{{Type: EntryConfChange, Data: ConfChange{Type: ConfChangeAddNode, NodeID: 4}.Marshal()}}}); err != nil {
		t.Fatal(err)
	}
	nw.send(leader.readMessages()...)
	nw.send(Message{From: 1, To: 1, Type: MsgBeat})
	applyAll()
	if leader.prs[4].IsLearner || len(leader.voterIDs()) != 4 {
		t.Fatalf("node 4 was not promoted: %v", leader.confState())
	}
	// With 4 voters the quorum is 3: isolating two nodes blocks commits.
	nw.isolate(3)
	nw.isolate(4)
	before := leader.raftLog.committed
	nw.propose(1, "blocked")
	if leader.raftLog.committed != before {
		t.Fatalf("committed with 2 of 4 voters")
	}
}

func TestMembershipRemoveLeader(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	leader := nw.peers[1]
	if err := leader.Step(Message{From: 1, Type: MsgProp, Entries: []Entry{{Type: EntryConfChange, Data: ConfChange{Type: ConfChangeRemoveNode, NodeID: 1}.Marshal()}}}); err != nil {
		t.Fatal(err)
	}
	nw.send(leader.readMessages()...)
	for _, e := range leader.raftLog.nextEnts() {
		if e.Type == EntryConfChange {
			cc, _ := UnmarshalConfChange(e.Data)
			leader.applyConfChange(cc)
		}
		leader.raftLog.appliedTo(e.Index)
	}
	if leader.state == StateLeader {
		t.Fatalf("removed leader did not step down")
	}
	if leader.promotable() {
		t.Fatalf("removed node is still promotable")
	}
}

func TestRemoveShrinksQuorum(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	nw.isolate(3)
	leader := nw.peers[1]
	nw.isolate(2)
	nw.propose(1, "x")
	if leader.raftLog.committed != 1 {
		t.Fatalf("committed alone")
	}
	// Removing two voters directly (as if applied) leaves a single-node
	// quorum, which commits the pending entry.
	leader.applyConfChange(ConfChange{Type: ConfChangeRemoveNode, NodeID: 3})
	leader.applyConfChange(ConfChange{Type: ConfChangeRemoveNode, NodeID: 2})
	if leader.raftLog.committed != 2 {
		t.Fatalf("committed = %d, want 2", leader.raftLog.committed)
	}
}

func TestStepDownOnHigherTerm(t *testing.T) {
	nw := newNetwork(t, 3, nil)
	nw.elect(1)
	nw.send(Message{From: 2, To: 1, Type: MsgAppResp, Term: 5})
	if nw.peers[1].state != StateFollower || nw.peers[1].Term != 5 {
		t.Fatalf("state=%s term=%d", nw.peers[1].state, nw.peers[1].Term)
	}
}

func TestElectionTimeoutRandomized(t *testing.T) {
	r := newTestRaft(1, 10, 1, newStorageWithVoters(1, 2, 3))
	seen := map[int]bool{}
	for i := 0; i < 200; i++ {
		r.resetRandomizedElectionTimeout()
		to := r.randomizedElectionTimeout
		if to < 10 || to >= 20 {
			t.Fatalf("timeout %d outside [10,20)", to)
		}
		seen[to] = true
	}
	if len(seen) < 5 {
		t.Fatalf("timeouts not randomized: %v", seen)
	}
}

func TestTickTriggersElection(t *testing.T) {
	nw := newNetwork(t, 3, func(c *Config) { c.PreVote = true; c.CheckQuorum = true })
	for i := 0; i < 100 && nw.peers[1].state != StateLeader && nw.peers[2].state != StateLeader && nw.peers[3].state != StateLeader; i++ {
		nw.tickAll()
	}
	leaders := 0
	for _, p := range nw.peers {
		if p.state == StateLeader {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("leaders = %d, want 1", leaders)
	}
	// The leader stays leader under heartbeats.
	for i := 0; i < 100; i++ {
		nw.tickAll()
	}
	leaders = 0
	for _, p := range nw.peers {
		if p.state == StateLeader {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("leaders after ticking = %d, want 1", leaders)
	}
}

func TestMessageEncodingRoundTrip(t *testing.T) {
	m := Message{
		Type: MsgApp, To: 2, From: 1, Term: 7, LogTerm: 6, Index: 41, Commit: 40,
		Entries:  []Entry{{Term: 7, Index: 42, Data: []byte("hello")}, {Term: 7, Index: 43, Type: EntryConfChange}},
		Snapshot: &Snapshot{Metadata: SnapshotMetadata{Index: 9, Term: 2, ConfState: ConfState{Voters: []uint64{1, 2}, Learners: []uint64{3}}}, Data: []byte("s")},
		Reject:   true, RejectHint: 5, Context: []byte("ctx"),
	}
	w := codec.NewWriter(0)
	EncodeMessage(w, &m)
	got := DecodeMessage(codec.NewReader(w.Buf))
	if !reflect.DeepEqual(got, m) {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, m)
	}
}

// TestFigure7 checks that a new leader brings each of the follower logs
// of Figure 7 in the Raft paper in line with its own.
func TestFigure7(t *testing.T) {
	leaderTerms := []uint64{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
	followers := map[string][]uint64{
		"a": {1, 1, 1, 4, 4, 5, 5, 6, 6},
		"b": {1, 1, 1, 4},
		"c": {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6},
		"d": {1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7},
		"e": {1, 1, 1, 4, 4, 4, 4},
		"f": {1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3},
	}
	voters := []uint64{1, 2, 3}
	for name, terms := range followers {
		leader := nodeWithLog(1, voters, leaderTerms...)
		leader.Term = 7
		follower := nodeWithLog(2, voters, terms...)
		follower.Term = 7
		// Node 3 has an empty log and grants its vote, so node 1 wins
		// term 8 even when the follower refuses.
		helper := newTestRaft(3, 10, 1, newStorageWithVoters(voters...))
		nw := newNetworkFrom(t, leader, follower, helper)
		nw.elect(1)
		if leader.state != StateLeader || leader.Term != 8 {
			t.Fatalf("(%s) leader state=%s term=%d", name, leader.state, leader.Term)
		}
		nw.propose(1, "x")
		le := leader.raftLog.allEntries()
		fe := follower.raftLog.allEntries()
		if len(le) != len(fe) {
			t.Fatalf("(%s) follower has %d entries, leader %d", name, len(fe), len(le))
		}
		for i := range le {
			if le[i].Index != fe[i].Index || le[i].Term != fe[i].Term {
				t.Fatalf("(%s) entry %d differs: %+v vs %+v", name, i, fe[i], le[i])
			}
		}
		if leader.raftLog.committed != leader.raftLog.lastIndex() {
			t.Fatalf("(%s) leader committed %d of %d", name, leader.raftLog.committed, leader.raftLog.lastIndex())
		}
	}
}
