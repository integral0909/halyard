package raft

import "fmt"

// ProgressState is the replication mode the leader uses for a follower.
type ProgressState uint8

// Replication modes.
const (
	// ProgressProbe sends at most one append per heartbeat interval until
	// the leader finds the point where the logs match.
	ProgressProbe ProgressState = iota
	// ProgressReplicate streams appends optimistically, bounded by the
	// inflight window.
	ProgressReplicate
	// ProgressSnapshot waits for a snapshot to be applied.
	ProgressSnapshot
)

func (s ProgressState) String() string {
	switch s {
	case ProgressProbe:
		return "probe"
	case ProgressReplicate:
		return "replicate"
	case ProgressSnapshot:
		return "snapshot"
	}
	return fmt.Sprintf("progress(%d)", uint8(s))
}

// Progress is the leader's view of one follower.
type Progress struct {
	Match, Next uint64
	State       ProgressState
	// PendingSnapshot is the index of the snapshot being sent.
	PendingSnapshot uint64
	// RecentActive is set when the follower has been heard from since the
	// last check-quorum round.
	RecentActive bool
	// ProbeSent pauses a probing follower until the next heartbeat
	// response.
	ProbeSent bool
	// IsLearner marks a non-voting member.
	IsLearner bool

	inflights *inflights
}

func newProgress(next uint64, maxInflight int, learner bool) *Progress {
	return &Progress{Next: next, inflights: newInflights(maxInflight), IsLearner: learner, RecentActive: true}
}

func (pr *Progress) resetState(state ProgressState) {
	pr.ProbeSent = false
	pr.PendingSnapshot = 0
	pr.State = state
	pr.inflights.reset()
}

// BecomeProbe moves the follower to probing.
func (pr *Progress) BecomeProbe() {
	if pr.State == ProgressSnapshot {
		pendingSnapshot := pr.PendingSnapshot
		pr.resetState(ProgressProbe)
		pr.Next = max(pr.Match+1, pendingSnapshot+1)
	} else {
		pr.resetState(ProgressProbe)
		pr.Next = pr.Match + 1
	}
}

// BecomeReplicate moves the follower to streaming replication.
func (pr *Progress) BecomeReplicate() {
	pr.resetState(ProgressReplicate)
	pr.Next = pr.Match + 1
}

// BecomeSnapshot marks a snapshot at index snapshoti as in flight.
func (pr *Progress) BecomeSnapshot(snapshoti uint64) {
	pr.resetState(ProgressSnapshot)
	pr.PendingSnapshot = snapshoti
}

// MaybeUpdate records an acknowledgement up to n. It returns false if the
// acknowledgement is stale.
func (pr *Progress) MaybeUpdate(n uint64) bool {
	updated := false
	if pr.Match < n {
		pr.Match = n
		updated = true
		pr.ProbeSent = false
	}
	pr.Next = max(pr.Next, n+1)
	return updated
}

// OptimisticUpdate advances Next after sending entries up to n.
func (pr *Progress) OptimisticUpdate(n uint64) { pr.Next = n + 1 }

// MaybeDecrTo handles a rejected append. rejected is the index the leader
// tried to append after; matchHint is the follower's suggestion of where
// the logs may match. It returns false if the rejection is stale.
func (pr *Progress) MaybeDecrTo(rejected, matchHint uint64) bool {
	if pr.State == ProgressReplicate {
		if rejected <= pr.Match {
			return false
		}
		pr.Next = pr.Match + 1
		return true
	}
	if pr.Next-1 != rejected {
		return false
	}
	pr.Next = max(min(rejected, matchHint+1), 1)
	pr.ProbeSent = false
	return true
}

// IsPaused reports whether the leader should hold off sending appends.
func (pr *Progress) IsPaused() bool {
	switch pr.State {
	case ProgressProbe:
		return pr.ProbeSent
	case ProgressReplicate:
		return pr.inflights.full()
	case ProgressSnapshot:
		return true
	}
	return false
}

func (pr *Progress) String() string {
	return fmt.Sprintf("%s match=%d next=%d learner=%v", pr.State, pr.Match, pr.Next, pr.IsLearner)
}

// inflights is a bounded FIFO of the last index of each in-flight append.
type inflights struct {
	buf  []uint64
	size int
}

func newInflights(size int) *inflights { return &inflights{size: size} }

func (in *inflights) add(i uint64) {
	if in.full() {
		panic("cannot add into a full inflights")
	}
	in.buf = append(in.buf, i)
}

// freeLE frees all inflights with an index <= to.
func (in *inflights) freeLE(to uint64) {
	n := 0
	for n < len(in.buf) && in.buf[n] <= to {
		n++
	}
	in.buf = in.buf[n:]
	if len(in.buf) == 0 {
		in.buf = nil
	}
}

func (in *inflights) freeFirstOne() {
	if len(in.buf) > 0 {
		in.buf = in.buf[1:]
	}
}

func (in *inflights) full() bool { return len(in.buf) >= in.size }
func (in *inflights) count() int { return len(in.buf) }
func (in *inflights) reset()     { in.buf = nil }

// readOnly tracks pending ReadIndex requests on the leader.
type readOnly struct {
	pending map[string]*readIndexStatus
	queue   []string
}

type readIndexStatus struct {
	req   Message
	index uint64
	acks  map[uint64]bool
}

func newReadOnly() *readOnly { return &readOnly{pending: map[string]*readIndexStatus{}} }

func (ro *readOnly) addRequest(index uint64, m Message) {
	ctx := string(m.Context)
	if _, ok := ro.pending[ctx]; ok {
		return
	}
	ro.pending[ctx] = &readIndexStatus{index: index, req: m, acks: map[uint64]bool{}}
	ro.queue = append(ro.queue, ctx)
}

// recvAck records a heartbeat acknowledgement and returns the acks so far.
func (ro *readOnly) recvAck(id uint64, context []byte) map[uint64]bool {
	rs, ok := ro.pending[string(context)]
	if !ok {
		return nil
	}
	rs.acks[id] = true
	return rs.acks
}

// advance returns and removes all requests up to and including the one
// with the context of m.
func (ro *readOnly) advance(m Message) []*readIndexStatus {
	ctx := string(m.Context)
	var rss []*readIndexStatus
	i := 0
	found := false
	for _, okctx := range ro.queue {
		i++
		rs, ok := ro.pending[okctx]
		if !ok {
			panic("cannot find corresponding read state from pending map")
		}
		rss = append(rss, rs)
		if okctx == ctx {
			found = true
			break
		}
	}
	if !found {
		return nil
	}
	ro.queue = ro.queue[i:]
	for _, rs := range rss {
		delete(ro.pending, string(rs.req.Context))
	}
	return rss
}

func (ro *readOnly) lastPendingRequestCtx() []byte {
	if len(ro.queue) == 0 {
		return nil
	}
	return []byte(ro.queue[len(ro.queue)-1])
}
