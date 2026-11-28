package node

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"

	"github.com/integral0909/halyard/internal/codec"
	"github.com/integral0909/halyard/kv"
	"github.com/integral0909/halyard/meta"
	"github.com/integral0909/halyard/raft"
	"github.com/integral0909/halyard/wal"
	"github.com/integral0909/halyard/wire"
)

type dataStore = kv.Store

func newDataStore(start, end []byte, epoch, applied uint64) *kv.Store {
	s := kv.New(start, end, epoch)
	s.SetApplied(applied)
	return s
}

// State machine kinds, stored as the first byte of snapshot data.
const (
	smKV   byte = 1
	smMeta byte = 2
)

// Entry kinds, stored as the first byte of normal entry data.
const (
	entKV   byte = 1
	entMeta byte = 2
)

func encodeSM(kind byte, data []byte) []byte {
	out := make([]byte, 0, len(data)+1)
	out = append(out, kind)
	return append(out, data...)
}

func encodeEntry(kind byte, propID, origin uint64, payload []byte) []byte {
	w := codec.NewWriter(len(payload) + 16)
	w.Byte(kind)
	w.Uvarint(propID)
	w.Uvarint(origin)
	w.Buf = append(w.Buf, payload...)
	return w.Buf
}

func decodeEntry(data []byte) (kind byte, propID, origin uint64, payload []byte, err error) {
	r := codec.NewReader(data)
	kind = r.Byte()
	propID = r.Uvarint()
	origin = r.Uvarint()
	if r.Err() != nil {
		return 0, 0, 0, nil, r.Err()
	}
	return kind, propID, origin, data[len(data)-r.Len():], nil
}

// outcome is the result of a proposal once it is applied (or fails).
type outcome struct {
	code   wire.Code
	err    string
	leader uint64
	kv     kv.Result
	meta   uint64
}

type proposal struct {
	deadline uint64
	done     func(outcome)
	// data is the entry as proposed. A proposal is only completed by an
	// entry with exactly this content, so an entry left over from an
	// earlier run of this node can never answer a new request.
	data []byte
}

type pendingRead struct {
	req      *wire.Request
	reply    func(*wire.Response)
	deadline uint64
	index    uint64
}

// replica is one Raft group on this host.
type replica struct {
	h    *Host
	id   uint64
	kind byte
	rn   *raft.RawNode
	st   *wal.Store

	kv   *kv.Store
	meta *meta.State

	initialized bool
	conf        raft.ConfState
	confIndex   uint64
	applied     uint64
	snapIndex   uint64

	lead uint64
	role raft.StateType
	term uint64

	proposals map[uint64]*proposal
	readBatch []*pendingRead
	readWait  map[string][]*pendingRead
	readReady []*pendingRead

	job            *moveJob
	removed        bool
	lastLeaderTick uint64
}

// openReplica opens a group's storage. With boot set, it first writes the
// group's initial snapshot (and, if given, a hard state to keep).
func (h *Host) openReplica(id uint64, boot *raft.Snapshot, preserve *raft.HardState) (*replica, error) {
	dir := h.groupDir(id)
	if boot != nil {
		// Start clean: a leftover directory from an earlier, destroyed
		// replica must not be mixed in.
		_ = h.fs.RemoveAll(dir)
	}
	st, err := wal.OpenStore(h.fs, dir, h.cfg.WAL)
	if err != nil {
		return nil, err
	}
	h.Metrics.TornBytes += st.TornBytes
	if boot != nil {
		if err := st.Bootstrap(*boot); err != nil {
			st.Close()
			return nil, err
		}
		if preserve != nil && preserve.Term >= boot.Metadata.Term {
			hs := raft.HardState{Term: preserve.Term, Vote: preserve.Vote, Commit: boot.Metadata.Index}
			if preserve.Term == boot.Metadata.Term && preserve.Vote == raft.None {
				hs.Vote = raft.None
			}
			if err := st.WAL.Save(hs, nil, true); err != nil {
				st.Close()
				return nil, err
			}
			st.Mem.SetHardState(hs)
		}
	}
	r := &replica{
		h:              h,
		id:             id,
		kind:           smKV,
		st:             st,
		proposals:      map[uint64]*proposal{},
		readWait:       map[string][]*pendingRead{},
		lastLeaderTick: h.ticks,
	}
	if id == meta.ControllerGroup {
		r.kind = smMeta
	}
	if !st.Snapshot.IsEmpty() {
		if err := r.restoreSM(st.Snapshot); err != nil {
			st.Close()
			return nil, err
		}
	}
	rn, err := raft.NewRawNode(&raft.Config{
		ID:              h.id,
		ElectionTick:    h.cfg.ElectionTicks,
		HeartbeatTick:   h.cfg.HeartbeatTicks,
		Storage:         st.Mem,
		Applied:         r.applied,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 128,
		CheckQuorum:     true,
		PreVote:         true,
		Rand:            rand.New(rand.NewSource(h.rng.Int63())),
	})
	if err != nil {
		st.Close()
		return nil, err
	}
	r.rn = rn
	h.groups[id] = r
	return r, nil
}

func (r *replica) restoreSM(snap raft.Snapshot) error {
	data := snap.Data
	if len(data) == 0 {
		return errors.New("node: empty snapshot data")
	}
	switch data[0] {
	case smKV:
		s, err := kv.Restore(data[1:])
		if err != nil {
			return err
		}
		r.kv = s
		r.kind = smKV
	case smMeta:
		s, err := meta.RestoreState(data[1:])
		if err != nil {
			return err
		}
		r.meta = s
		r.kind = smMeta
	default:
		return fmt.Errorf("node: unknown snapshot kind %d", data[0])
	}
	r.initialized = true
	r.applied = snap.Metadata.Index
	r.snapIndex = snap.Metadata.Index
	r.conf = snap.Metadata.ConfState.Clone()
	return nil
}

func (r *replica) smSnapshot() []byte {
	if r.kind == smMeta {
		return encodeSM(smMeta, r.meta.Snapshot())
	}
	return encodeSM(smKV, r.kv.Snapshot())
}

func (r *replica) handleReady() {
	h := r.h
	rd := r.rn.Ready()
	if rd.SoftState != nil {
		wasLeader := r.role == raft.StateLeader
		r.lead = rd.SoftState.Lead
		r.role = rd.SoftState.RaftState
		if wasLeader != (r.role == raft.StateLeader) {
			h.Metrics.LeaderChanges++
		}
		if wasLeader && r.role != raft.StateLeader {
			r.failAll(wire.CodeNotLeader, "leadership lost")
		}
	}
	if !rd.HardState.IsEmpty() {
		r.term = rd.HardState.Term
	}
	if err := r.st.SaveReady(&rd); err != nil {
		panic(fmt.Sprintf("node %d group %d: storage failure: %v", h.id, r.id, err))
	}
	if !rd.Snapshot.IsEmpty() {
		if err := r.restoreSM(rd.Snapshot); err != nil {
			panic(fmt.Sprintf("node %d group %d: bad snapshot: %v", h.id, r.id, err))
		}
		h.Metrics.SnapshotsApplied++
	}
	var snapTargets []uint64
	for _, m := range rd.Messages {
		h.enqueue(r.id, m)
		if m.Type == raft.MsgSnap {
			snapTargets = append(snapTargets, m.To)
			h.Metrics.SnapshotsSent++
		}
	}
	for _, rs := range rd.ReadStates {
		r.onReadState(rs)
	}
	for _, e := range rd.CommittedEntries {
		r.applyEntry(e)
	}
	r.rn.Advance(rd)
	for _, to := range snapTargets {
		// The transport does not report delivery. Assume success; if the
		// snapshot was lost the follower will reject the next append and
		// the leader will send another.
		r.rn.ReportSnapshot(to, false)
	}
	r.serveReads()
	r.maybeSnapshot()
}

func (r *replica) maybeSnapshot() {
	h := r.h
	if !r.initialized || r.removed || r.applied < r.snapIndex+h.cfg.SnapshotEntries {
		return
	}
	if err := r.st.CreateSnapshot(r.applied, r.conf, r.smSnapshot(), h.cfg.CatchUpEntries); err != nil {
		panic(fmt.Sprintf("node %d group %d: snapshot failure: %v", h.id, r.id, err))
	}
	r.snapIndex = r.applied
	h.Metrics.SnapshotsTaken++
}

func (r *replica) applyEntry(e raft.Entry) {
	h := r.h
	r.applied = e.Index
	switch e.Type {
	case raft.EntryNormal:
		if len(e.Data) == 0 {
			return
		}
		kind, propID, origin, payload, err := decodeEntry(e.Data)
		if err != nil {
			panic(fmt.Sprintf("node %d group %d: bad entry at %d: %v", h.id, r.id, e.Index, err))
		}
		var out outcome
		switch {
		case kind == entKV && r.kv != nil:
			cmd, err := kv.DecodeCommand(codec.NewReader(payload))
			if err != nil {
				out = outcome{code: wire.CodeBadRequest, err: err.Error()}
				break
			}
			res := r.kv.Apply(e.Index, &cmd)
			out = outcome{code: wire.Code(res.Code), kv: res.Result}
			if res.Split != nil {
				h.onSplit(r, res.NewGroup, res.Split)
			}
		case kind == entMeta && r.meta != nil:
			v, err := r.meta.Apply(payload)
			out = outcome{code: wire.CodeOK, meta: v}
			if err != nil {
				out = outcome{code: wire.CodeBadRequest, err: err.Error()}
			}
		default:
			out = outcome{code: wire.CodeBadRequest, err: "entry kind does not match group"}
		}
		r.finish(origin, propID, e.Data, out)
	case raft.EntryConfChange:
		cc, err := raft.UnmarshalConfChange(e.Data)
		if err != nil {
			panic(fmt.Sprintf("node %d group %d: bad conf change: %v", h.id, r.id, err))
		}
		cs := r.rn.ApplyConfChange(cc)
		r.conf = cs.Clone()
		r.confIndex = e.Index
		if cc.Type == raft.ConfChangeRemoveNode && cc.NodeID == h.id {
			r.removed = true
		}
		var propID, origin uint64
		if len(cc.Context) > 0 {
			cr := codec.NewReader(cc.Context)
			propID, origin = cr.Uvarint(), cr.Uvarint()
		}
		r.finish(origin, propID, e.Data, outcome{code: wire.CodeOK})
	}
}

func (r *replica) finish(origin, propID uint64, data []byte, out outcome) {
	if origin != r.h.id {
		return
	}
	if p := r.proposals[propID]; p != nil && bytes.Equal(p.data, data) {
		delete(r.proposals, propID)
		p.done(out)
	}
}

// propose submits a normal entry. done is called when it applies, or
// with an error if it is dropped, times out, or leadership is lost.
func (r *replica) propose(kind byte, payload []byte, done func(outcome)) {
	id := r.h.newID()
	data := encodeEntry(kind, id, r.h.id, payload)
	if err := r.rn.Propose(data); err != nil {
		done(outcome{code: wire.CodeNotLeader, leader: r.lead, err: err.Error()})
		return
	}
	r.proposals[id] = &proposal{deadline: r.h.ticks + r.h.cfg.RequestTimeoutTicks, done: done, data: data}
}

func (r *replica) proposeConfChange(cc raft.ConfChange, done func(outcome)) {
	id := r.h.newID()
	w := codec.NewWriter(8)
	w.Uvarint(id)
	w.Uvarint(r.h.id)
	cc.Context = w.Buf
	data := cc.Marshal()
	if err := r.rn.ProposeConfChange(cc); err != nil {
		code := wire.CodeNotLeader
		if errors.Is(err, raft.ErrConfChangePending) {
			code = wire.CodeUnavailable
		}
		done(outcome{code: code, leader: r.lead, err: err.Error()})
		return
	}
	r.proposals[id] = &proposal{deadline: r.h.ticks + r.h.cfg.RequestTimeoutTicks, done: done, data: data}
}

// flushReads starts one ReadIndex round for all reads queued since the
// last round.
func (r *replica) flushReads() {
	if len(r.readBatch) == 0 {
		return
	}
	batch := r.readBatch
	r.readBatch = nil
	w := codec.NewWriter(8)
	w.Uvarint(r.h.newID())
	ctx := w.Buf
	if err := r.rn.ReadIndex(ctx); err != nil {
		for _, p := range batch {
			p.reply(&wire.Response{Code: wire.CodeUnavailable, Leader: r.lead, Err: err.Error()})
		}
		return
	}
	r.readWait[string(ctx)] = batch
}

func (r *replica) onReadState(rs raft.ReadState) {
	batch := r.readWait[string(rs.RequestCtx)]
	delete(r.readWait, string(rs.RequestCtx))
	for _, p := range batch {
		p.index = rs.Index
		r.readReady = append(r.readReady, p)
	}
}

// serveReads answers reads whose read index has been applied.
func (r *replica) serveReads() {
	if len(r.readReady) == 0 {
		return
	}
	keep := r.readReady[:0]
	var ready []*pendingRead
	for _, p := range r.readReady {
		if p.index <= r.applied {
			ready = append(ready, p)
		} else {
			keep = append(keep, p)
		}
	}
	r.readReady = keep
	for _, p := range ready {
		p.reply(r.serveRead(p.req))
	}
}

// expire fails requests that waited too long.
func (r *replica) expire() {
	now := r.h.ticks
	var ids []uint64
	for id, p := range r.proposals {
		if p.deadline <= now {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		p := r.proposals[id]
		delete(r.proposals, id)
		p.done(outcome{code: wire.CodeTimeout, leader: r.lead, err: "proposal timed out"})
	}
	var ctxs []string
	for ctx, batch := range r.readWait {
		if len(batch) > 0 && batch[0].deadline <= now {
			ctxs = append(ctxs, ctx)
		}
	}
	sort.Strings(ctxs)
	for _, ctx := range ctxs {
		batch := r.readWait[ctx]
		delete(r.readWait, ctx)
		for _, p := range batch {
			p.reply(&wire.Response{Code: wire.CodeTimeout, Leader: r.lead, Err: "read timed out"})
		}
	}
}

// failAll fails every pending request on this replica.
func (r *replica) failAll(code wire.Code, msg string) {
	var ids []uint64
	for id := range r.proposals {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	props := r.proposals
	r.proposals = map[uint64]*proposal{}
	for _, id := range ids {
		props[id].done(outcome{code: code, leader: r.lead, err: msg})
	}
	var ctxs []string
	for ctx := range r.readWait {
		ctxs = append(ctxs, ctx)
	}
	sort.Strings(ctxs)
	waits := r.readWait
	r.readWait = map[string][]*pendingRead{}
	pending := append(append([]*pendingRead(nil), r.readBatch...), r.readReady...)
	r.readBatch, r.readReady = nil, nil
	for _, ctx := range ctxs {
		pending = append(pending, waits[ctx]...)
	}
	for _, p := range pending {
		p.reply(&wire.Response{Code: code, Leader: r.lead, Err: msg})
	}
	if r.job != nil {
		j := r.job
		r.job = nil
		j.reply(&wire.Response{Code: code, Leader: r.lead, Err: msg})
	}
}

// desc returns the shard descriptor of a data group.
func (r *replica) desc() meta.ShardDesc {
	start, end, epoch := r.kv.Range()
	return meta.ShardDesc{
		ID: r.id, Start: start, End: end, Epoch: epoch, ConfIndex: r.confIndex,
		Voters: append([]uint64(nil), r.conf.Voters...), Learners: append([]uint64(nil), r.conf.Learners...),
	}
}

func (r *replica) status() wire.GroupStatus {
	st := r.rn.Status()
	g := wire.GroupStatus{
		ID: r.id, Role: st.SoftState.RaftState.String(), Term: st.HardState.Term, Leader: st.SoftState.Lead,
		Commit: st.HardState.Commit, Applied: r.applied, LastIndex: st.LastIndex,
		Voters: r.conf.Voters, Learners: r.conf.Learners,
	}
	switch {
	case !r.initialized:
		g.Kind = "uninitialized"
	case r.kind == smMeta:
		g.Kind = "controller"
	default:
		g.Kind = "data"
		g.Start, g.End, g.Epoch = r.kv.Range()
		g.Keys = uint64(r.kv.Len())
	}
	return g
}
