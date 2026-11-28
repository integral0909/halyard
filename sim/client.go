package sim

import (
	"fmt"
	"math"

	"github.com/integral0909/halyard/internal/codec"
	"github.com/integral0909/halyard/linearize"
	"github.com/integral0909/halyard/meta"
	"github.com/integral0909/halyard/wire"
)

// Client is a simulated client. It routes by key with a cached shard
// map, follows leader hints, retries with the same sequence number until
// it gets an answer or gives up, and records every operation.
//
// It mirrors the logic of the real client library, written in an
// event-driven style so that it runs inside the simulation.
type Client struct {
	c     *Cluster
	index int
	// ID is the session ID used for deduplication.
	ID uint64

	smap    meta.ShardMap
	hasMap  bool
	leaders map[uint64]uint64

	seq     uint64
	op      *clientOp
	reqID   uint64
	stopAt  int64
	stopped bool

	// Settings.
	RequestTimeoutMs int64
	GiveUpMs         int64
	ReadAnyReplica   bool
	Keys             []string
	NextOp           func(cl *Client) *Op

	// Results.
	Completed, Unknown, Errors int
	ErrorLog                   []string
	lastSeen                   map[string]string
	valueSeq                   int
}

// Op is an operation a client runs.
type Op struct {
	KV linearize.KVInput
	// Admin operations are not part of the history.
	Admin    wire.Op
	AdminKey []byte
	From, To uint64
	// OnDone is called with the final response of an admin op.
	OnDone func(*wire.Response)
}

type clientOp struct {
	Op
	seq      uint64
	call     int64
	giveUpAt int64
	needMap  bool
	target   uint64
	group    uint64
	attempts int
}

// History collects operations from all clients.
type History struct {
	Ops []linearize.Operation
}

func (c *Cluster) newClient(index int, id uint64) *Client {
	cl := &Client{
		c: c, index: index, ID: id, leaders: map[uint64]uint64{},
		RequestTimeoutMs: 300, GiveUpMs: 4000, lastSeen: map[string]string{},
	}
	c.clients[id] = cl
	return cl
}

// Start begins running operations until stopAt (virtual time).
func (cl *Client) Start(stopAt int64) {
	cl.stopAt = stopAt
	cl.c.after(1+cl.c.rng.Int63n(20), cl.next)
}

// Run executes a single operation now (used for admin ops).
func (cl *Client) Run(op *Op) {
	cl.begin(op)
}

func (cl *Client) next() {
	if cl.op != nil || cl.stopped {
		return
	}
	if cl.c.now >= cl.stopAt || cl.NextOp == nil {
		cl.stopped = true
		return
	}
	op := cl.NextOp(cl)
	if op == nil {
		cl.stopped = true
		return
	}
	cl.begin(op)
}

func (cl *Client) begin(op *Op) {
	o := &clientOp{Op: *op, call: cl.c.now, giveUpAt: cl.c.now + cl.GiveUpMs}
	if op.Admin == 0 && op.KV.Kind != linearize.KVGet {
		cl.seq++
		o.seq = cl.seq
	}
	cl.op = o
	cl.send()
}

func (cl *Client) key() []byte {
	if cl.op.Admin != 0 {
		return cl.op.AdminKey
	}
	return []byte(cl.op.KV.Key)
}

func (cl *Client) pick(ids []uint64) uint64 {
	if len(ids) == 0 {
		return 1
	}
	return ids[cl.c.rng.Intn(len(ids))]
}

func (cl *Client) send() {
	op := cl.op
	if op == nil {
		return
	}
	op.attempts++
	if !cl.hasMap || op.needMap {
		cl.fetchMap()
		return
	}
	d := cl.smap.Lookup(cl.key())
	if d == nil {
		op.needMap = true
		cl.retryAfter(20)
		return
	}
	op.group = d.ID
	target := cl.leaders[d.ID]
	if target == 0 || (cl.ReadAnyReplica && op.Admin == 0 && op.KV.Kind == linearize.KVGet) {
		target = cl.pick(d.Voters)
	}
	op.target = target
	req := &wire.Request{Group: d.ID, Key: cl.key(), ClientID: cl.ID, Seq: op.seq}
	if op.Admin != 0 {
		req.Op = op.Admin
		req.ClientID, req.Seq = 0, 0
		req.From, req.Node = op.From, op.To
	} else {
		in := op.KV
		switch in.Kind {
		case linearize.KVGet:
			req.Op = wire.OpGet
			req.ClientID, req.Seq = 0, 0
		case linearize.KVPut:
			req.Op = wire.OpPut
			req.Value = []byte(in.Value)
		case linearize.KVDelete:
			req.Op = wire.OpDelete
		case linearize.KVCAS:
			req.Op = wire.OpCAS
			req.Value = []byte(in.Value)
			req.Expect = []byte(in.Expect)
			req.ExpectAbsent = in.ExpectAbsent
		}
	}
	cl.dispatch(target, req, cl.onResponse)
}

func (cl *Client) dispatch(target uint64, req *wire.Request, handler func(*wire.Response)) {
	cl.reqID++
	id := cl.reqID
	req.ID = id
	cl.c.sendRequest(cl, target, req, func(resp *wire.Response) {
		if cl.reqID != id || cl.op == nil {
			return
		}
		handler(resp)
	})
	timeout := cl.RequestTimeoutMs
	if req.Op == wire.OpMove || req.Op == wire.OpSplit {
		timeout *= 10
	}
	cl.c.after(timeout, func() {
		if cl.reqID != id || cl.op == nil {
			return
		}
		// No answer: assume the node is gone and try elsewhere.
		delete(cl.leaders, cl.op.group)
		cl.retryAfter(0)
	})
}

func (cl *Client) fetchMap() {
	target := cl.leaders[meta.ControllerGroup]
	if target == 0 {
		target = cl.pick(cl.c.opts.Bootstrap)
	}
	cl.dispatch(target, &wire.Request{Op: wire.OpShardMap}, func(resp *wire.Response) {
		switch resp.Code {
		case wire.CodeOK:
			m, err := meta.DecodeShardMap(codec.NewReader(resp.Payload))
			if err != nil {
				cl.fail(fmt.Sprintf("bad shard map: %v", err))
				return
			}
			if !cl.hasMap || m.Version >= cl.smap.Version {
				cl.smap = m
			}
			cl.hasMap = true
			cl.op.needMap = false
			cl.leaders[meta.ControllerGroup] = target
			cl.retryAfter(0)
		case wire.CodeNotLeader:
			if resp.Leader != 0 {
				cl.leaders[meta.ControllerGroup] = resp.Leader
			} else {
				delete(cl.leaders, meta.ControllerGroup)
			}
			cl.retryAfter(5)
		default:
			delete(cl.leaders, meta.ControllerGroup)
			cl.retryAfter(20)
		}
	})
}

func (cl *Client) onResponse(resp *wire.Response) {
	op := cl.op
	switch resp.Code {
	case wire.CodeOK, wire.CodeNotFound, wire.CodeCASFailed:
		if op.Admin != 0 {
			cl.complete(linearize.KVOutput{}, resp)
			return
		}
		out := linearize.KVOutput{}
		switch op.KV.Kind {
		case linearize.KVGet:
			out.Found = resp.Code == wire.CodeOK
			out.Value = string(resp.Value)
		case linearize.KVDelete:
			out.Existed = resp.Existed
		case linearize.KVCAS:
			out.OK = resp.Code == wire.CodeOK
		}
		cl.complete(out, resp)
	case wire.CodeNotLeader:
		if resp.Leader != 0 && resp.Leader != op.target {
			cl.leaders[op.group] = resp.Leader
			cl.retryAfter(1)
		} else {
			delete(cl.leaders, op.group)
			cl.retryAfter(10)
		}
	case wire.CodeWrongShard:
		op.needMap = true
		cl.retryAfter(5)
	case wire.CodeTimeout, wire.CodeUnavailable:
		if op.Admin != 0 && resp.Code == wire.CodeUnavailable {
			cl.retryAfter(50)
			return
		}
		delete(cl.leaders, op.group)
		cl.retryAfter(20)
	default:
		if op.Admin != 0 {
			cl.complete(linearize.KVOutput{}, resp)
			return
		}
		cl.fail(fmt.Sprintf("t=%d client %d: unexpected %s for %s: %s", cl.c.now, cl.index, resp.Code, linearize.DescribeKV(op.KV, linearize.KVOutput{}), resp.Err))
	}
}

func (cl *Client) retryAfter(ms int64) {
	cl.reqID++ // forget the outstanding request
	op := cl.op
	if op == nil {
		return
	}
	if cl.c.now >= op.giveUpAt {
		cl.giveUp()
		return
	}
	cl.c.after(ms+1, func() {
		if cl.op == op {
			cl.send()
		}
	})
}

func (cl *Client) giveUp() {
	op := cl.op
	cl.op = nil
	if op.Admin != 0 {
		if op.OnDone != nil {
			op.OnDone(&wire.Response{Code: wire.CodeTimeout, Err: "client gave up"})
		}
	} else if op.KV.Kind != linearize.KVGet {
		// The write may or may not have happened, at any time after the
		// call.
		cl.c.history.Ops = append(cl.c.history.Ops, linearize.Operation{
			ClientID: cl.index, Input: op.KV, Call: op.call,
			Output: linearize.KVOutput{Unknown: true}, Return: math.MaxInt64,
		})
		cl.Unknown++
	}
	cl.c.after(1+cl.c.rng.Int63n(10), cl.next)
}

func (cl *Client) fail(msg string) {
	cl.Errors++
	cl.ErrorLog = append(cl.ErrorLog, msg)
	cl.op = nil
	cl.reqID++
	cl.c.after(1, cl.next)
}

func (cl *Client) complete(out linearize.KVOutput, resp *wire.Response) {
	op := cl.op
	cl.op = nil
	cl.reqID++
	if op.Admin != 0 {
		if op.OnDone != nil {
			op.OnDone(resp)
		}
	} else {
		cl.c.history.Ops = append(cl.c.history.Ops, linearize.Operation{
			ClientID: cl.index, Input: op.KV, Call: op.call, Output: out, Return: cl.c.now,
		})
		cl.Completed++
		switch {
		case op.KV.Kind == linearize.KVGet && out.Found:
			cl.lastSeen[op.KV.Key] = out.Value
		case op.KV.Kind == linearize.KVPut || (op.KV.Kind == linearize.KVCAS && out.OK):
			cl.lastSeen[op.KV.Key] = op.KV.Value
		case op.KV.Kind == linearize.KVDelete:
			delete(cl.lastSeen, op.KV.Key)
		}
	}
	cl.c.after(cl.c.rng.Int63n(15), cl.next)
}

// RandomOp is the default workload: gets, puts, deletes and CAS on a
// small key set. Values are unique so that a read pins down which write
// it saw.
func RandomOp(cl *Client) *Op {
	rng := cl.c.rng
	key := cl.Keys[rng.Intn(len(cl.Keys))]
	cl.valueSeq++
	val := fmt.Sprintf("c%d-%d", cl.index, cl.valueSeq)
	switch p := rng.Intn(100); {
	case p < 40:
		return &Op{KV: linearize.KVInput{Kind: linearize.KVGet, Key: key}}
	case p < 70:
		return &Op{KV: linearize.KVInput{Kind: linearize.KVPut, Key: key, Value: val}}
	case p < 80:
		return &Op{KV: linearize.KVInput{Kind: linearize.KVDelete, Key: key}}
	default:
		in := linearize.KVInput{Kind: linearize.KVCAS, Key: key, Value: val}
		if last, ok := cl.lastSeen[key]; ok && rng.Intn(4) != 0 {
			in.Expect = last
		} else {
			in.ExpectAbsent = true
		}
		return &Op{KV: in}
	}
}
