// Package node is the server core: one Host per process runs many Raft
// groups (multi-raft), routes requests to them, and runs the background
// work of the cluster (shard reports, splits, replica moves, garbage
// collection of removed replicas).
//
// A Host is single-threaded and does no I/O of its own except through its
// filesystem and its Transport. Time only moves when Tick is called. The
// TCP server and the deterministic simulator both drive the same Host;
// the simulator does it with a seeded random source, a simulated network
// and a simulated disk.
package node

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"strconv"

	"github.com/integral0909/halyard/internal/codec"
	"github.com/integral0909/halyard/meta"
	"github.com/integral0909/halyard/raft"
	"github.com/integral0909/halyard/vfs"
	"github.com/integral0909/halyard/wal"
	"github.com/integral0909/halyard/wire"
)

// Transport delivers envelopes to other nodes. Send must not block and
// may drop messages; Raft and the request layer both retry.
type Transport interface {
	Send(to uint64, env *wire.Envelope)
}

// Config configures a Host.
type Config struct {
	ID      uint64
	DataDir string
	FS      vfs.FS
	// Peers maps every node ID to its address. It seeds the node table of
	// a new cluster.
	Peers map[uint64]string
	// Bootstrap lists the nodes that form a new cluster: they host the
	// controller and the first shard. A node in this list with an empty
	// data directory creates the initial state.
	Bootstrap []uint64

	ElectionTicks  int
	HeartbeatTicks int
	// SnapshotEntries is the number of applied entries after which a
	// group takes a snapshot and compacts its log.
	SnapshotEntries uint64
	// CatchUpEntries is the number of entries kept after a snapshot for
	// followers that are slightly behind.
	CatchUpEntries uint64
	// RequestTimeoutTicks bounds how long a proposal or read may wait.
	RequestTimeoutTicks uint64
	// ReportTicks is the interval between shard reports to the
	// controller.
	ReportTicks uint64
	// GCTicks is how long a replica must be without a leader before the
	// host asks the controller whether it was removed.
	GCTicks uint64
	WAL     wal.Options
	// Seed drives every random choice the host makes. It must differ
	// between runs of the same node (the server uses the start time).
	Seed int64
	// Logf receives diagnostics; nil discards them.
	Logf func(format string, args ...any)

	// UnsafeLocalReads serves reads from the local state of any replica
	// without ReadIndex. It breaks linearizability and exists only so
	// tests can check that the checker notices.
	UnsafeLocalReads bool
}

func (c *Config) fill() {
	if c.ElectionTicks == 0 {
		c.ElectionTicks = 10
	}
	if c.HeartbeatTicks == 0 {
		c.HeartbeatTicks = 2
	}
	if c.SnapshotEntries == 0 {
		c.SnapshotEntries = 10000
	}
	if c.CatchUpEntries == 0 {
		c.CatchUpEntries = 1000
	}
	if c.RequestTimeoutTicks == 0 {
		c.RequestTimeoutTicks = 100
	}
	if c.ReportTicks == 0 {
		c.ReportTicks = 20
	}
	if c.GCTicks == 0 {
		c.GCTicks = 300
	}
	if c.FS == nil {
		c.FS = vfs.OS{}
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
}

// Initial log position of every new group. All replicas of a new group
// start from a snapshot at this position, built the same way on each.
const (
	initialIndex = 10
	initialTerm  = 5
)

// Host runs the Raft groups of one node.
type Host struct {
	cfg  Config
	id   uint64
	fs   vfs.FS
	tr   Transport
	rng  *rand.Rand
	logf func(string, ...any)

	ticks      uint64
	groups     map[uint64]*replica
	tombstones map[uint64]bool
	outbox     map[uint64][]wire.GroupMessage
	nextID     uint64
	calls      map[uint64]*call
	ctrlHint   uint64
	ctrlRotate int

	reports   map[uint64]*reportState
	gcPending bool
	closed    bool
	// deferProcess makes HandleEnvelope and HandleRequest leave the call
	// to Process to the caller, so that a batch of inputs is processed
	// (and synced) once.
	deferProcess bool

	// Metrics counts events for tests and status output.
	Metrics Metrics
}

// Metrics are counters kept by a Host.
type Metrics struct {
	// TornBytes is the number of bytes dropped from WAL tails at open.
	TornBytes int64
	// SnapshotsSent and SnapshotsApplied count Raft snapshot transfers.
	SnapshotsSent, SnapshotsApplied int
	// SnapshotsTaken counts local log compactions.
	SnapshotsTaken int
	// LeaderChanges counts role changes to or from leader.
	LeaderChanges int
	// Splits counts split groups created on this node.
	Splits int
	// Destroyed counts replicas removed from this node.
	Destroyed int
}

type call struct {
	deadline uint64
	cb       func(*wire.Response)
}

type reportState struct {
	desc     meta.ShardDesc
	at       uint64
	inflight bool
	done     bool
}

// ErrClosed is returned after Close.
var ErrClosed = errors.New("node: host is closed")

// NewHost opens the data directory, restores every group found there and,
// for a fresh bootstrap node, creates the initial groups.
func NewHost(cfg Config, tr Transport) (*Host, error) {
	cfg.fill()
	if cfg.ID == 0 {
		return nil, errors.New("node: id must not be zero")
	}
	h := &Host{
		cfg:        cfg,
		id:         cfg.ID,
		fs:         cfg.FS,
		tr:         tr,
		rng:        rand.New(rand.NewSource(cfg.Seed ^ int64(cfg.ID)*7919)),
		logf:       cfg.Logf,
		groups:     map[uint64]*replica{},
		tombstones: map[uint64]bool{},
		outbox:     map[uint64][]wire.GroupMessage{},
		calls:      map[uint64]*call{},
		reports:    map[uint64]*reportState{},
	}
	// Proposal, read and call IDs start at a random base. Entries
	// proposed by an earlier run of this node can still commit after a
	// restart; with a counter starting at zero, such an entry could match
	// a new proposal with the same ID and answer the wrong request.
	h.nextID = uint64(h.rng.Uint32()) << 32
	if err := h.fs.MkdirAll(h.groupsDir()); err != nil {
		return nil, err
	}
	if err := h.loadTombstones(); err != nil {
		return nil, err
	}
	names, err := h.fs.List(h.groupsDir())
	if err != nil {
		return nil, err
	}
	for _, n := range names {
		id, err := strconv.ParseUint(n, 10, 64)
		if err != nil {
			continue
		}
		if h.tombstones[id] {
			_ = h.fs.RemoveAll(h.groupDir(id))
			continue
		}
		if _, err := h.openReplica(id, nil, nil); err != nil {
			return nil, fmt.Errorf("node %d: open group %d: %w", h.id, id, err)
		}
	}
	if len(h.groups) == 0 && containsID(cfg.Bootstrap, h.id) {
		if err := h.bootstrap(); err != nil {
			return nil, err
		}
	}
	return h, nil
}

func (h *Host) groupsDir() string { return filepath.Join(h.cfg.DataDir, "groups") }
func (h *Host) groupDir(id uint64) string {
	return filepath.Join(h.groupsDir(), strconv.FormatUint(id, 10))
}
func (h *Host) tombstonePath() string { return filepath.Join(h.cfg.DataDir, "tombstones") }

// ID returns the node ID.
func (h *Host) ID() uint64 { return h.id }

// Ticks returns the number of ticks so far.
func (h *Host) Ticks() uint64 { return h.ticks }

func (h *Host) newID() uint64 {
	h.nextID++
	return h.nextID
}

func (h *Host) bootstrap() error {
	var nodes []meta.NodeDesc
	for id, addr := range h.cfg.Peers {
		nodes = append(nodes, meta.NodeDesc{ID: id, Addr: addr})
	}
	for _, id := range h.cfg.Bootstrap {
		if _, ok := h.cfg.Peers[id]; !ok {
			nodes = append(nodes, meta.NodeDesc{ID: id})
		}
	}
	voters := append([]uint64(nil), h.cfg.Bootstrap...)
	sort.Slice(voters, func(i, j int) bool { return voters[i] < voters[j] })
	cs := raft.ConfState{Voters: voters}
	ctrl := meta.NewState(nodes, voters)
	ctrlSnap := raft.Snapshot{
		Metadata: raft.SnapshotMetadata{Index: initialIndex, Term: initialTerm, ConfState: cs},
		Data:     encodeSM(smMeta, ctrl.Snapshot()),
	}
	if _, err := h.openReplica(meta.ControllerGroup, &ctrlSnap, nil); err != nil {
		return err
	}
	data := newDataStore(nil, nil, 1, initialIndex)
	dataSnap := raft.Snapshot{
		Metadata: raft.SnapshotMetadata{Index: initialIndex, Term: initialTerm, ConfState: cs.Clone()},
		Data:     encodeSM(smKV, data.Snapshot()),
	}
	_, err := h.openReplica(meta.FirstDataGroup, &dataSnap, nil)
	return err
}

func (h *Host) loadTombstones() error {
	data, err := h.fs.ReadFile(h.tombstonePath())
	if err != nil {
		if errors.Is(err, vfs.ErrNotExist) {
			return nil
		}
		return err
	}
	r := codec.NewReader(data)
	for _, id := range r.Uvarints() {
		h.tombstones[id] = true
	}
	return r.Err()
}

func (h *Host) saveTombstones() error {
	ids := make([]uint64, 0, len(h.tombstones))
	for id := range h.tombstones {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	w := codec.NewWriter(16)
	w.Uvarints(ids)
	return vfs.WriteFileAtomic(h.fs, h.tombstonePath(), w.Buf)
}

func (h *Host) sortedGroups() []uint64 {
	ids := make([]uint64, 0, len(h.groups))
	for id := range h.groups {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// Tick advances time by one tick and runs periodic work.
func (h *Host) Tick() {
	if h.closed {
		return
	}
	h.ticks++
	for _, id := range h.sortedGroups() {
		r := h.groups[id]
		if r == nil {
			continue
		}
		r.rn.Tick()
		r.expire()
		if r.lead != raft.None {
			r.lastLeaderTick = h.ticks
		}
		if r.job != nil {
			h.stepMove(r)
		}
	}
	h.expireCalls()
	if h.ticks%h.cfg.ReportTicks == 0 {
		h.reportShards()
	}
	if h.ticks%(h.cfg.GCTicks/3+1) == 0 {
		h.maybeGC()
	}
	h.Process()
}

func (h *Host) expireCalls() {
	var ids []uint64
	for id, c := range h.calls {
		if c.deadline <= h.ticks {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		c := h.calls[id]
		delete(h.calls, id)
		c.cb(&wire.Response{ID: id, Code: wire.CodeTimeout, Err: "internal call timed out"})
	}
}

// HandleEnvelope processes an envelope from another node.
func (h *Host) HandleEnvelope(env *wire.Envelope) {
	if h.closed {
		return
	}
	switch env.Kind {
	case wire.KindRaft:
		for i := range env.Raft {
			h.stepRaft(env.From, &env.Raft[i])
		}
	case wire.KindRequest:
		from := env.From
		req := env.Req
		h.handle(req, func(resp *wire.Response) {
			resp.ID = req.ID
			h.tr.Send(from, &wire.Envelope{Kind: wire.KindResponse, From: h.id, Resp: resp})
		})
	case wire.KindResponse:
		if c := h.calls[env.Resp.ID]; c != nil {
			delete(h.calls, env.Resp.ID)
			c.cb(env.Resp)
		}
	}
	if !h.deferProcess {
		h.Process()
	}
}

// SetBatching controls whether HandleEnvelope and HandleRequest call
// Process themselves. With batching on, the caller must call Process
// after a batch of inputs.
func (h *Host) SetBatching(on bool) { h.deferProcess = on }

func (h *Host) stepRaft(from uint64, gm *wire.GroupMessage) {
	r := h.groups[gm.Group]
	if r == nil {
		if h.tombstones[gm.Group] {
			return
		}
		switch gm.Msg.Type {
		case raft.MsgApp, raft.MsgHeartbeat, raft.MsgSnap, raft.MsgVote, raft.MsgPreVote, raft.MsgTimeoutNow:
		default:
			return
		}
		// A message from a member of a group we do not have yet: we were
		// added to it, or it was split off a group we have not caught up
		// on. Create an empty replica; the leader will send a snapshot.
		var err error
		r, err = h.openReplica(gm.Group, nil, nil)
		if err != nil {
			h.logf("node %d: create replica %d: %v", h.id, gm.Group, err)
			return
		}
	}
	if gm.Msg.Type == raft.MsgApp || gm.Msg.Type == raft.MsgHeartbeat || gm.Msg.Type == raft.MsgSnap {
		r.lastLeaderTick = h.ticks
	}
	_ = r.rn.Step(gm.Msg)
}

// HandleRequest processes a client request. reply is called exactly
// once, possibly later.
func (h *Host) HandleRequest(req *wire.Request, reply func(*wire.Response)) {
	if h.closed {
		reply(&wire.Response{ID: req.ID, Code: wire.CodeUnavailable, Err: ErrClosed.Error()})
		return
	}
	id := req.ID
	h.handle(req, func(resp *wire.Response) {
		resp.ID = id
		reply(resp)
	})
	if !h.deferProcess {
		h.Process()
	}
}

// Process handles all pending Raft work and flushes outgoing messages. It
// is called after every input; callers outside the package rarely need it.
func (h *Host) Process() {
	if h.closed {
		return
	}
	for iter := 0; iter < 64; iter++ {
		busy := false
		for _, id := range h.sortedGroups() {
			r := h.groups[id]
			if r == nil {
				continue
			}
			r.flushReads()
			if r.rn.HasReady() {
				busy = true
				r.handleReady()
			}
			if r.removed {
				h.destroy(r, true)
			}
		}
		if !busy {
			break
		}
	}
	h.flush()
}

func (h *Host) enqueue(group uint64, m raft.Message) {
	h.outbox[m.To] = append(h.outbox[m.To], wire.GroupMessage{Group: group, Msg: m})
}

func (h *Host) flush() {
	if len(h.outbox) == 0 {
		return
	}
	dests := make([]uint64, 0, len(h.outbox))
	for to := range h.outbox {
		dests = append(dests, to)
	}
	sort.Slice(dests, func(i, j int) bool { return dests[i] < dests[j] })
	for _, to := range dests {
		msgs := h.outbox[to]
		delete(h.outbox, to)
		h.tr.Send(to, &wire.Envelope{Kind: wire.KindRaft, From: h.id, Raft: msgs})
	}
}

// call sends an internal request to another node (or handles it locally)
// and calls cb with the response or a timeout.
func (h *Host) call(to uint64, req *wire.Request, cb func(*wire.Response)) {
	req.ID = h.newID()
	if to == h.id {
		h.handle(req, cb)
		return
	}
	h.calls[req.ID] = &call{deadline: h.ticks + h.cfg.RequestTimeoutTicks, cb: cb}
	h.tr.Send(to, &wire.Envelope{Kind: wire.KindRequest, From: h.id, Req: req})
}

// controllerMembers returns the nodes that host the controller group.
func (h *Host) controllerMembers() []uint64 {
	if r := h.groups[meta.ControllerGroup]; r != nil && r.initialized {
		return append([]uint64(nil), r.conf.Voters...)
	}
	if len(h.cfg.Bootstrap) > 0 {
		return append([]uint64(nil), h.cfg.Bootstrap...)
	}
	ids := make([]uint64, 0, len(h.cfg.Peers))
	for id := range h.cfg.Peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// controllerCall sends a request to the controller leader, following
// leader hints and trying other members, up to a few attempts.
func (h *Host) controllerCall(req *wire.Request, cb func(*wire.Response)) {
	h.controllerAttempt(req, 0, cb)
}

func (h *Host) controllerAttempt(req *wire.Request, attempt int, cb func(*wire.Response)) {
	target := h.ctrlHint
	if r := h.groups[meta.ControllerGroup]; r != nil && r.role == raft.StateLeader {
		target = h.id
	}
	if target == raft.None {
		members := h.controllerMembers()
		if len(members) == 0 {
			cb(&wire.Response{Code: wire.CodeUnavailable, Err: "no controller members known"})
			return
		}
		h.ctrlRotate++
		target = members[h.ctrlRotate%len(members)]
	}
	r2 := *req
	h.call(target, &r2, func(resp *wire.Response) {
		if resp.Code == wire.CodeNotLeader || resp.Code == wire.CodeTimeout || resp.Code == wire.CodeUnavailable {
			if resp.Code == wire.CodeNotLeader && resp.Leader != raft.None && resp.Leader != target {
				h.ctrlHint = resp.Leader
			} else {
				h.ctrlHint = raft.None
			}
			if attempt < 4 && resp.Code != wire.CodeTimeout {
				h.controllerAttempt(req, attempt+1, cb)
				return
			}
		}
		cb(resp)
	})
}

// createReplica makes an empty replica for a group this node is being
// added to.
func (h *Host) createReplica(group uint64) error {
	if h.tombstones[group] {
		return fmt.Errorf("node %d: group %d was removed from this node and cannot be re-added", h.id, group)
	}
	if h.groups[group] != nil {
		return nil
	}
	_, err := h.openReplica(group, nil, nil)
	return err
}

// destroy removes a replica and its data.
func (h *Host) destroy(r *replica, tombstone bool) {
	if h.groups[r.id] != r {
		return
	}
	r.failAll(wire.CodeNotLeader, "replica removed from this node")
	_ = r.st.Close()
	delete(h.groups, r.id)
	delete(h.reports, r.id)
	if tombstone {
		h.tombstones[r.id] = true
		if err := h.saveTombstones(); err != nil {
			h.logf("node %d: save tombstones: %v", h.id, err)
		}
	}
	if err := h.fs.RemoveAll(h.groupDir(r.id)); err != nil {
		h.logf("node %d: remove group %d: %v", h.id, r.id, err)
	}
	h.Metrics.Destroyed++
	h.logf("node %d: destroyed replica of group %d (tombstone=%v)", h.id, r.id, tombstone)
}

// onSplit creates the right-hand group of a split on this node.
func (h *Host) onSplit(parent *replica, newGroup uint64, right *dataStore) {
	if h.tombstones[newGroup] {
		return
	}
	var preserve *raft.HardState
	if existing := h.groups[newGroup]; existing != nil {
		if existing.initialized {
			// Already created, either earlier or from a snapshot sent by
			// the new group's leader.
			return
		}
		// An empty replica created from an early message. It may have
		// voted; keep its term and vote so it cannot vote twice.
		hs := existing.rn.Status().HardState
		preserve = &hs
		h.destroy(existing, false)
	}
	right.SetApplied(initialIndex)
	snap := raft.Snapshot{
		Metadata: raft.SnapshotMetadata{Index: initialIndex, Term: initialTerm, ConfState: parent.conf.Clone()},
		Data:     encodeSM(smKV, right.Snapshot()),
	}
	r, err := h.openReplica(newGroup, &snap, preserve)
	if err != nil {
		panic(fmt.Sprintf("node %d: create split group %d: %v", h.id, newGroup, err))
	}
	h.Metrics.Splits++
	if parent.role == raft.StateLeader {
		// Start the election right away instead of waiting a timeout.
		_ = r.rn.Campaign()
	}
}

// reportShards sends the descriptors of groups led here to the controller
// when they changed, and every so often even if not.
func (h *Host) reportShards() {
	for _, id := range h.sortedGroups() {
		r := h.groups[id]
		if r == nil || r.kind != smKV || !r.initialized || r.role != raft.StateLeader {
			continue
		}
		h.report(r, false)
	}
}

func (h *Host) report(r *replica, force bool) {
	d := r.desc()
	st := h.reports[r.id]
	if st == nil {
		st = &reportState{}
		h.reports[r.id] = st
	}
	if st.inflight {
		return
	}
	if !force && st.done && st.desc.Equal(&d) && h.ticks-st.at < 10*h.cfg.ReportTicks {
		return
	}
	st.inflight = true
	h.controllerCall(&wire.Request{Op: wire.OpReportShard, Payload: meta.EncodeReport(&d)}, func(resp *wire.Response) {
		st.inflight = false
		if resp.Code == wire.CodeOK {
			st.desc = d
			st.at = h.ticks
			st.done = true
		}
	})
}

// maybeGC asks the controller about replicas that have been without a
// leader for a long time, and removes those that are no longer members.
func (h *Host) maybeGC() {
	if h.gcPending {
		return
	}
	var suspects []uint64
	for _, id := range h.sortedGroups() {
		r := h.groups[id]
		if r.kind == smMeta && r.initialized {
			continue
		}
		if r.id == meta.ControllerGroup {
			continue
		}
		if h.ticks-r.lastLeaderTick > h.cfg.GCTicks {
			suspects = append(suspects, id)
		}
	}
	if len(suspects) == 0 {
		return
	}
	h.gcPending = true
	h.controllerCall(&wire.Request{Op: wire.OpShardMap}, func(resp *wire.Response) {
		h.gcPending = false
		if resp.Code != wire.CodeOK {
			return
		}
		m, err := meta.DecodeShardMap(codec.NewReader(resp.Payload))
		if err != nil {
			return
		}
		for _, id := range suspects {
			r := h.groups[id]
			if r == nil || h.ticks-r.lastLeaderTick <= h.cfg.GCTicks {
				continue
			}
			d := m.Shard(id)
			if d == nil {
				continue
			}
			member := containsID(d.Voters, h.id) || containsID(d.Learners, h.id)
			if !member && (!r.initialized || d.ConfIndex >= r.confIndex) {
				h.destroy(r, true)
			}
		}
	})
}

// Close closes every group. The host cannot be used afterwards.
func (h *Host) Close() {
	if h.closed {
		return
	}
	h.closed = true
	for _, id := range h.sortedGroups() {
		r := h.groups[id]
		r.failAll(wire.CodeUnavailable, ErrClosed.Error())
		_ = r.st.Close()
	}
}

// Status describes every group on this node.
func (h *Host) Status() wire.NodeStatus {
	s := wire.NodeStatus{ID: h.id, Ticks: h.ticks}
	for _, id := range h.sortedGroups() {
		s.Groups = append(s.Groups, h.groups[id].status())
	}
	return s
}

// LeaderOf returns the leader this node knows for group, and whether it
// has a replica of the group.
func (h *Host) LeaderOf(group uint64) (uint64, bool) {
	r := h.groups[group]
	if r == nil {
		return 0, false
	}
	return r.lead, true
}

// HasGroup reports whether this node has an initialized replica of group.
func (h *Host) HasGroup(group uint64) bool {
	r := h.groups[group]
	return r != nil && r.initialized
}

// ShardMap returns the local controller replica's map, if any. It may be
// stale; it is meant for tests and status output.
func (h *Host) ShardMap() (meta.ShardMap, bool) {
	r := h.groups[meta.ControllerGroup]
	if r == nil || r.meta == nil {
		return meta.ShardMap{}, false
	}
	return r.meta.Map(), true
}

// DataDigest returns a digest of a data group's state for consistency
// checks in tests, with its applied index.
func (h *Host) DataDigest(group uint64) (digest []byte, applied uint64, ok bool) {
	r := h.groups[group]
	if r == nil || r.kv == nil {
		return nil, 0, false
	}
	return r.kv.Snapshot(), r.applied, true
}

func containsID(ids []uint64, id uint64) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

func keyInRange(key, start, end []byte) bool {
	return bytes.Compare(key, start) >= 0 && (end == nil || bytes.Compare(key, end) < 0)
}
