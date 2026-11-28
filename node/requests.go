package node

import (
	"bytes"
	"fmt"

	"github.com/integral0909/halyard/internal/codec"
	"github.com/integral0909/halyard/kv"
	"github.com/integral0909/halyard/meta"
	"github.com/integral0909/halyard/raft"
	"github.com/integral0909/halyard/wire"
)

func errResp(code wire.Code, leader uint64, format string, args ...any) *wire.Response {
	return &wire.Response{Code: code, Leader: leader, Err: fmt.Sprintf(format, args...)}
}

// leaderReplica returns the replica of group if this node leads it, or a
// response that tells the client where to go.
func (h *Host) leaderReplica(group uint64, kind byte) (*replica, *wire.Response) {
	r := h.groups[group]
	if r == nil || !r.initialized {
		return nil, errResp(wire.CodeNotLeader, raft.None, "node %d has no replica of group %d", h.id, group)
	}
	if r.kind != kind {
		return nil, errResp(wire.CodeBadRequest, raft.None, "group %d has the wrong kind for this request", group)
	}
	if r.role != raft.StateLeader {
		return nil, errResp(wire.CodeNotLeader, r.lead, "node %d is not the leader of group %d", h.id, group)
	}
	return r, nil
}

func (h *Host) handle(req *wire.Request, reply func(*wire.Response)) {
	switch req.Op {
	case wire.OpGet, wire.OpScan:
		if h.cfg.UnsafeLocalReads {
			if lr := h.groups[req.Group]; lr != nil && lr.initialized && lr.kind == smKV {
				reply(lr.serveRead(req))
				return
			}
		}
		r, resp := h.leaderReplica(req.Group, smKV)
		if resp != nil {
			reply(resp)
			return
		}
		if !r.kv.Contains(req.Key) {
			reply(errResp(wire.CodeWrongShard, raft.None, "key is not in group %d", req.Group))
			return
		}
		r.readBatch = append(r.readBatch, &pendingRead{req: req, reply: reply, deadline: h.ticks + h.cfg.RequestTimeoutTicks})
	case wire.OpPut, wire.OpDelete, wire.OpCAS:
		r, resp := h.leaderReplica(req.Group, smKV)
		if resp != nil {
			reply(resp)
			return
		}
		if !r.kv.Contains(req.Key) {
			reply(errResp(wire.CodeWrongShard, raft.None, "key is not in group %d", req.Group))
			return
		}
		cmd := kv.Command{Key: req.Key, Value: req.Value, Expect: req.Expect, ExpectAbsent: req.ExpectAbsent, ClientID: req.ClientID, Seq: req.Seq}
		switch req.Op {
		case wire.OpPut:
			cmd.Op = kv.OpPut
		case wire.OpDelete:
			cmd.Op = kv.OpDelete
		case wire.OpCAS:
			cmd.Op = kv.OpCAS
		}
		w := codec.NewWriter(32 + len(req.Key) + len(req.Value))
		cmd.Encode(w)
		r.propose(entKV, w.Buf, func(o outcome) { reply(o.response()) })
	case wire.OpShardMap:
		r, resp := h.leaderReplica(meta.ControllerGroup, smMeta)
		if resp != nil {
			reply(resp)
			return
		}
		r.readBatch = append(r.readBatch, &pendingRead{req: req, reply: reply, deadline: h.ticks + h.cfg.RequestTimeoutTicks})
	case wire.OpReportShard, wire.OpAllocGroup:
		r, resp := h.leaderReplica(meta.ControllerGroup, smMeta)
		if resp != nil {
			reply(resp)
			return
		}
		payload := req.Payload
		if req.Op == wire.OpAllocGroup {
			payload = meta.EncodeAlloc()
		}
		r.propose(entMeta, payload, func(o outcome) {
			resp := o.response()
			resp.Version = o.meta
			reply(resp)
		})
	case wire.OpStatus:
		st := h.Status()
		w := codec.NewWriter(256)
		st.Encode(w)
		reply(&wire.Response{Code: wire.CodeOK, Payload: w.Buf})
	case wire.OpSplit:
		h.startSplit(req, reply)
	case wire.OpMove:
		h.startMove(req, reply)
	case wire.OpTransferLeader:
		r, resp := h.leaderReplica(req.Group, h.kindOf(req.Group))
		if resp != nil {
			reply(resp)
			return
		}
		if !r.conf.IsVoter(req.Node) {
			reply(errResp(wire.CodeBadRequest, r.lead, "node %d is not a voter of group %d", req.Node, req.Group))
			return
		}
		r.rn.TransferLeadership(req.Node)
		reply(&wire.Response{Code: wire.CodeOK, Leader: req.Node})
	case wire.OpCreateReplica:
		if err := h.createReplica(req.Group); err != nil {
			reply(errResp(wire.CodeError, raft.None, "%v", err))
			return
		}
		reply(&wire.Response{Code: wire.CodeOK})
	default:
		reply(errResp(wire.CodeBadRequest, raft.None, "unknown op %d", req.Op))
	}
}

func (h *Host) kindOf(group uint64) byte {
	if group == meta.ControllerGroup {
		return smMeta
	}
	return smKV
}

func (o outcome) response() *wire.Response {
	resp := &wire.Response{Code: o.code, Leader: o.leader, Err: o.err}
	resp.Value = o.kv.Value
	resp.Version = o.kv.Version
	resp.Existed = o.kv.Existed
	return resp
}

// serveRead answers a read from the local state. The caller has made
// sure the state is fresh enough (or that it does not matter).
func (r *replica) serveRead(req *wire.Request) *wire.Response {
	switch req.Op {
	case wire.OpShardMap:
		if r.meta == nil {
			return errResp(wire.CodeBadRequest, raft.None, "not a controller group")
		}
		m := r.meta.Map()
		w := codec.NewWriter(256)
		m.Encode(w)
		return &wire.Response{Code: wire.CodeOK, Payload: w.Buf}
	case wire.OpGet:
		if !r.kv.Contains(req.Key) {
			return errResp(wire.CodeWrongShard, raft.None, "key is not in group %d", r.id)
		}
		it := r.kv.Get(req.Key)
		if it == nil {
			return &wire.Response{Code: wire.CodeNotFound}
		}
		return &wire.Response{Code: wire.CodeOK, Value: it.Value, Version: it.Version}
	case wire.OpScan:
		if !r.kv.Contains(req.Key) {
			return errResp(wire.CodeWrongShard, raft.None, "scan start is not in group %d", r.id)
		}
		limit := int(req.Limit)
		items := r.kv.Scan(req.Key, req.End, limit)
		resp := &wire.Response{Code: wire.CodeOK}
		for _, it := range items {
			resp.KVs = append(resp.KVs, wire.KV{Key: it.Key, Value: it.Value, Version: it.Version})
		}
		_, end, _ := r.kv.Range()
		switch {
		case limit > 0 && len(items) == limit:
			// Resume right after the last key returned.
			resp.More = true
			resp.Value = append(append([]byte(nil), items[len(items)-1].Key...), 0)
		case end != nil && (req.End == nil || bytes.Compare(req.End, end) > 0):
			// The range continues in the next shard.
			resp.More = true
			resp.Value = append([]byte(nil), end...)
		}
		return resp
	}
	return errResp(wire.CodeBadRequest, raft.None, "not a read")
}

// startSplit splits the group at req.Key: it allocates a group ID from
// the controller, then proposes the split to the group. Every replica
// applies the split at the same log index and creates the new group with
// the same initial state.
func (h *Host) startSplit(req *wire.Request, reply func(*wire.Response)) {
	r, resp := h.leaderReplica(req.Group, smKV)
	if resp != nil {
		reply(resp)
		return
	}
	start, end, _ := r.kv.Range()
	if end != nil && bytes.Equal(req.Key, end) {
		reply(&wire.Response{Code: wire.CodeOK, Err: "already split at this key"})
		return
	}
	if !r.kv.Contains(req.Key) || bytes.Equal(req.Key, start) {
		reply(errResp(wire.CodeWrongShard, raft.None, "split key must be inside group %d and not its start", req.Group))
		return
	}
	group := r.id
	h.controllerCall(&wire.Request{Op: wire.OpAllocGroup}, func(resp *wire.Response) {
		if resp.Code != wire.CodeOK {
			reply(errResp(wire.CodeUnavailable, raft.None, "allocate group id: %s %s", resp.Code, resp.Err))
			return
		}
		newID := resp.Version
		r, lresp := h.leaderReplica(group, smKV)
		if lresp != nil {
			reply(lresp)
			return
		}
		cmd := kv.Command{Op: kv.OpSplit, Key: req.Key, NewGroup: newID}
		w := codec.NewWriter(32)
		cmd.Encode(w)
		r.propose(entKV, w.Buf, func(o outcome) {
			if o.code != wire.CodeOK {
				reply(o.response())
				return
			}
			if cur := h.groups[group]; cur != nil {
				h.report(cur, true)
			}
			if nr := h.groups[newID]; nr != nil && nr.initialized {
				h.report(nr, true)
			}
			reply(&wire.Response{Code: wire.CodeOK, Version: newID})
		})
	})
}

// moveJob moves one replica of a group from one node to another:
//
//  1. ask the target node to create an empty replica,
//  2. add it as a learner and wait until it has caught up,
//  3. promote it to voter,
//  4. remove the source (first handing off leadership if the source is
//     this node).
//
// Each step looks at the current configuration, so a move that was
// interrupted (for example by a leader change) continues where it
// stopped when the client sends it again.
type moveJob struct {
	from, to uint64
	reply    func(*wire.Response)
	deadline uint64
	waiting  bool
}

func (h *Host) startMove(req *wire.Request, reply func(*wire.Response)) {
	r, resp := h.leaderReplica(req.Group, smKV)
	if resp != nil {
		reply(resp)
		return
	}
	if req.Node == raft.None || req.Node == req.From {
		reply(errResp(wire.CodeBadRequest, r.lead, "move needs distinct source and target nodes"))
		return
	}
	if r.job != nil {
		reply(errResp(wire.CodeUnavailable, r.lead, "another move is running on group %d", r.id))
		return
	}
	r.job = &moveJob{from: req.From, to: req.Node, reply: reply, deadline: h.ticks + 10*h.cfg.RequestTimeoutTicks}
	h.stepMove(r)
}

func (h *Host) finishMove(r *replica, resp *wire.Response) {
	j := r.job
	r.job = nil
	if j != nil {
		j.reply(resp)
	}
}

func (h *Host) stepMove(r *replica) {
	j := r.job
	if j == nil {
		return
	}
	if h.ticks > j.deadline {
		h.finishMove(r, errResp(wire.CodeTimeout, r.lead, "move did not finish in time"))
		return
	}
	if j.waiting || r.rn.HasPendingConfChange() {
		return
	}
	group := r.id
	// stillMine reports whether the job is still attached to a live
	// replica (callbacks may run after the replica is gone).
	stillMine := func() bool { return h.groups[group] == r && r.job == j }
	conf := r.conf
	switch {
	case !conf.Contains(j.to):
		j.waiting = true
		h.call(j.to, &wire.Request{Op: wire.OpCreateReplica, Group: group}, func(resp *wire.Response) {
			if !stillMine() {
				return
			}
			if resp.Code != wire.CodeOK {
				j.waiting = false
				if resp.Code != wire.CodeTimeout {
					h.finishMove(r, errResp(wire.CodeError, r.lead, "create replica on node %d: %s %s", j.to, resp.Code, resp.Err))
				}
				return
			}
			r.proposeConfChange(raft.ConfChange{Type: raft.ConfChangeAddLearner, NodeID: j.to}, func(o outcome) {
				j.waiting = false
			})
		})
	case conf.IsLearner(j.to):
		st := r.rn.Status()
		if pr, ok := st.Progress[j.to]; ok && pr.Match >= st.HardState.Commit {
			j.waiting = true
			r.proposeConfChange(raft.ConfChange{Type: raft.ConfChangeAddNode, NodeID: j.to}, func(o outcome) {
				j.waiting = false
			})
		}
	case j.from != raft.None && conf.Contains(j.from):
		if j.from == h.id {
			// Hand off leadership first; the client retries the move on
			// the new leader, which finishes it.
			r.rn.TransferLeadership(j.to)
			h.finishMove(r, errResp(wire.CodeNotLeader, j.to, "transferring leadership away from the source node"))
			return
		}
		j.waiting = true
		r.proposeConfChange(raft.ConfChange{Type: raft.ConfChangeRemoveNode, NodeID: j.from}, func(o outcome) {
			j.waiting = false
		})
	default:
		h.report(r, true)
		h.finishMove(r, &wire.Response{Code: wire.CodeOK})
	}
}
