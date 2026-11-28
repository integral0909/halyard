// Package wire defines halyard's binary protocol. The same messages are
// used between nodes and between clients and nodes.
//
// On TCP every message is a frame: a 4-byte little-endian length followed
// by that many bytes of payload. The first byte of the payload is the
// envelope kind. A connection starts with a Hello frame that says whether
// the dialer is a node (and which one) or a client.
package wire

import (
	"bufio"
	"errors"
	"fmt"
	"io"

	"github.com/integral0909/halyard/internal/codec"
	"github.com/integral0909/halyard/raft"
)

// MaxFrame is the largest frame accepted (snapshots travel in one frame).
const MaxFrame = 512 << 20

// Op is a request type.
type Op uint8

// Requests. The internal ones are only sent between nodes.
const (
	OpGet Op = iota + 1
	OpPut
	OpDelete
	OpCAS
	OpScan
	OpShardMap
	OpStatus
	OpSplit
	OpMove
	OpTransferLeader
	// Internal.
	OpCreateReplica
	OpReportShard
	OpAllocGroup
)

var opNames = map[Op]string{
	OpGet: "get", OpPut: "put", OpDelete: "delete", OpCAS: "cas", OpScan: "scan",
	OpShardMap: "shardmap", OpStatus: "status", OpSplit: "split", OpMove: "move",
	OpTransferLeader: "transfer", OpCreateReplica: "create-replica",
	OpReportShard: "report-shard", OpAllocGroup: "alloc-group",
}

func (o Op) String() string {
	if s, ok := opNames[o]; ok {
		return s
	}
	return fmt.Sprintf("op(%d)", uint8(o))
}

// IsWrite reports whether the op changes data.
func (o Op) IsWrite() bool { return o == OpPut || o == OpDelete || o == OpCAS }

// Code is a response status. Values 0-5 match kv.Code.
type Code uint8

// Response codes.
const (
	CodeOK Code = iota
	CodeNotFound
	CodeCASFailed
	CodeWrongShard
	CodeStale
	CodeBadRequest
	// CodeNotLeader means the node is not the leader of the group; Leader
	// holds a hint if one is known.
	CodeNotLeader
	// CodeTimeout means the node gave up waiting; the outcome of a write
	// is unknown and the client should retry with the same sequence
	// number.
	CodeTimeout
	// CodeUnavailable means the group cannot serve right now (for
	// example a new leader has not committed an entry yet).
	CodeUnavailable
	CodeError
)

var codeNames = [...]string{"ok", "not found", "compare failed", "wrong shard", "stale", "bad request", "not leader", "timeout", "unavailable", "error"}

func (c Code) String() string {
	if int(c) < len(codeNames) {
		return codeNames[c]
	}
	return fmt.Sprintf("code(%d)", uint8(c))
}

// Retryable reports whether the client should retry the request,
// possibly on another node.
func (c Code) Retryable() bool {
	return c == CodeNotLeader || c == CodeTimeout || c == CodeUnavailable || c == CodeWrongShard
}

// Request is sent by a client or a node.
type Request struct {
	ID           uint64
	Op           Op
	Group        uint64
	Key          []byte
	Value        []byte
	Expect       []byte
	End          []byte
	ExpectAbsent bool
	Limit        uint32
	ClientID     uint64
	Seq          uint64
	// Node and From name nodes for move (to and from) and transfer.
	Node    uint64
	From    uint64
	Payload []byte
}

// KV is one key in a scan result.
type KV struct {
	Key     []byte
	Value   []byte
	Version uint64
}

// Response answers a request.
type Response struct {
	ID      uint64
	Code    Code
	Leader  uint64
	Value   []byte
	Version uint64
	Existed bool
	KVs     []KV
	// More is set on a scan that stopped at the shard boundary or limit.
	More    bool
	Payload []byte
	Err     string
}

// GroupMessage is a Raft message addressed to a group.
type GroupMessage struct {
	Group uint64
	Msg   raft.Message
}

// Kind is the envelope type.
type Kind uint8

// Envelope kinds.
const (
	KindHello Kind = iota + 1
	KindRaft
	KindRequest
	KindResponse
)

// Envelope is the unit sent over a connection.
type Envelope struct {
	Kind Kind
	// From is the sending node (0 for clients).
	From uint64
	Raft []GroupMessage
	Req  *Request
	Resp *Response
}

// Encode serializes the request.
func (q *Request) Encode(w *codec.Writer) {
	w.Uvarint(q.ID)
	w.Byte(byte(q.Op))
	w.Uvarint(q.Group)
	w.Bytes(q.Key)
	w.Bytes(q.Value)
	w.Bytes(q.Expect)
	w.Bool(q.End != nil)
	w.Bytes(q.End)
	w.Bool(q.ExpectAbsent)
	w.Uvarint(uint64(q.Limit))
	w.Uvarint(q.ClientID)
	w.Uvarint(q.Seq)
	w.Uvarint(q.Node)
	w.Uvarint(q.From)
	w.Bytes(q.Payload)
}

// DecodeRequest reads a request.
func DecodeRequest(r *codec.Reader) *Request {
	q := &Request{ID: r.Uvarint(), Op: Op(r.Byte()), Group: r.Uvarint(), Key: r.Bytes(), Value: r.Bytes(), Expect: r.Bytes()}
	hasEnd := r.Bool()
	q.End = r.Bytes()
	if hasEnd && q.End == nil {
		q.End = []byte{}
	} else if !hasEnd {
		q.End = nil
	}
	q.ExpectAbsent = r.Bool()
	q.Limit = uint32(r.Uvarint())
	q.ClientID = r.Uvarint()
	q.Seq = r.Uvarint()
	q.Node = r.Uvarint()
	q.From = r.Uvarint()
	q.Payload = r.Bytes()
	return q
}

// Encode serializes the response.
func (p *Response) Encode(w *codec.Writer) {
	w.Uvarint(p.ID)
	w.Byte(byte(p.Code))
	w.Uvarint(p.Leader)
	w.Bytes(p.Value)
	w.Uvarint(p.Version)
	w.Bool(p.Existed)
	w.Uvarint(uint64(len(p.KVs)))
	for _, kv := range p.KVs {
		w.Bytes(kv.Key)
		w.Bytes(kv.Value)
		w.Uvarint(kv.Version)
	}
	w.Bool(p.More)
	w.Bytes(p.Payload)
	w.String(p.Err)
}

// DecodeResponse reads a response.
func DecodeResponse(r *codec.Reader) *Response {
	p := &Response{ID: r.Uvarint(), Code: Code(r.Byte()), Leader: r.Uvarint(), Value: r.Bytes(), Version: r.Uvarint(), Existed: r.Bool()}
	n := r.Uvarint()
	if n > uint64(r.Len()) {
		r.Fail(codec.ErrTooLarge)
		return p
	}
	for i := uint64(0); i < n; i++ {
		p.KVs = append(p.KVs, KV{Key: r.Bytes(), Value: r.Bytes(), Version: r.Uvarint()})
	}
	p.More = r.Bool()
	p.Payload = r.Bytes()
	p.Err = r.String()
	return p
}

// Encode serializes the envelope (without the frame length).
func (e *Envelope) Encode(w *codec.Writer) {
	w.Byte(byte(e.Kind))
	w.Uvarint(e.From)
	switch e.Kind {
	case KindRaft:
		w.Uvarint(uint64(len(e.Raft)))
		for i := range e.Raft {
			w.Uvarint(e.Raft[i].Group)
			raft.EncodeMessage(w, &e.Raft[i].Msg)
		}
	case KindRequest:
		e.Req.Encode(w)
	case KindResponse:
		e.Resp.Encode(w)
	}
}

// ErrBadEnvelope is returned for undecodable input.
var ErrBadEnvelope = errors.New("wire: bad envelope")

// DecodeEnvelope reads an envelope.
func DecodeEnvelope(b []byte) (*Envelope, error) {
	r := codec.NewReader(b)
	e := &Envelope{Kind: Kind(r.Byte()), From: r.Uvarint()}
	switch e.Kind {
	case KindHello:
	case KindRaft:
		n := r.Uvarint()
		if n > uint64(r.Len()) {
			return nil, ErrBadEnvelope
		}
		e.Raft = make([]GroupMessage, n)
		for i := range e.Raft {
			e.Raft[i].Group = r.Uvarint()
			e.Raft[i].Msg = raft.DecodeMessage(r)
		}
	case KindRequest:
		e.Req = DecodeRequest(r)
	case KindResponse:
		e.Resp = DecodeResponse(r)
	default:
		return nil, fmt.Errorf("%w: kind %d", ErrBadEnvelope, e.Kind)
	}
	if r.Err() != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadEnvelope, r.Err())
	}
	return e, nil
}

// AppendFrame appends a framed envelope to buf.
func AppendFrame(buf []byte, e *Envelope) []byte {
	start := len(buf)
	buf = append(buf, 0, 0, 0, 0)
	w := codec.Writer{Buf: buf}
	e.Encode(&w)
	buf = w.Buf
	n := uint32(len(buf) - start - 4)
	buf[start] = byte(n)
	buf[start+1] = byte(n >> 8)
	buf[start+2] = byte(n >> 16)
	buf[start+3] = byte(n >> 24)
	return buf
}

// WriteFrame writes one framed envelope.
func WriteFrame(w io.Writer, e *Envelope) error {
	_, err := w.Write(AppendFrame(nil, e))
	return err
}

// ReadFrame reads one framed envelope.
func ReadFrame(r *bufio.Reader) (*Envelope, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := uint32(hdr[0]) | uint32(hdr[1])<<8 | uint32(hdr[2])<<16 | uint32(hdr[3])<<24
	if n == 0 || n > MaxFrame {
		return nil, fmt.Errorf("%w: frame length %d", ErrBadEnvelope, n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return DecodeEnvelope(buf)
}

// Status types returned by OpStatus.

// GroupStatus describes one replica on a node.
type GroupStatus struct {
	ID        uint64
	Kind      string
	Role      string
	Term      uint64
	Leader    uint64
	Commit    uint64
	Applied   uint64
	LastIndex uint64
	Voters    []uint64
	Learners  []uint64
	Start     []byte
	End       []byte
	Epoch     uint64
	Keys      uint64
}

// NodeStatus describes a node.
type NodeStatus struct {
	ID     uint64
	Ticks  uint64
	Groups []GroupStatus
}

// Encode serializes the status.
func (s *NodeStatus) Encode(w *codec.Writer) {
	w.Uvarint(s.ID)
	w.Uvarint(s.Ticks)
	w.Uvarint(uint64(len(s.Groups)))
	for _, g := range s.Groups {
		w.Uvarint(g.ID)
		w.String(g.Kind)
		w.String(g.Role)
		w.Uvarint(g.Term)
		w.Uvarint(g.Leader)
		w.Uvarint(g.Commit)
		w.Uvarint(g.Applied)
		w.Uvarint(g.LastIndex)
		w.Uvarints(g.Voters)
		w.Uvarints(g.Learners)
		w.Bytes(g.Start)
		w.Bool(g.End != nil)
		w.Bytes(g.End)
		w.Uvarint(g.Epoch)
		w.Uvarint(g.Keys)
	}
}

// DecodeNodeStatus reads a status.
func DecodeNodeStatus(b []byte) (NodeStatus, error) {
	r := codec.NewReader(b)
	s := NodeStatus{ID: r.Uvarint(), Ticks: r.Uvarint()}
	n := r.Uvarint()
	if n > uint64(r.Len()) {
		return s, ErrBadEnvelope
	}
	for i := uint64(0); i < n; i++ {
		g := GroupStatus{ID: r.Uvarint(), Kind: r.String(), Role: r.String(), Term: r.Uvarint(), Leader: r.Uvarint(),
			Commit: r.Uvarint(), Applied: r.Uvarint(), LastIndex: r.Uvarint(), Voters: r.Uvarints(), Learners: r.Uvarints(), Start: r.Bytes()}
		hasEnd := r.Bool()
		g.End = r.Bytes()
		if hasEnd && g.End == nil {
			g.End = []byte{}
		} else if !hasEnd {
			g.End = nil
		}
		g.Epoch = r.Uvarint()
		g.Keys = r.Uvarint()
		s.Groups = append(s.Groups, g)
	}
	return s, r.Err()
}
