// Package kv is the replicated state machine of a data shard: an ordered
// key-value map with per-key versions, compare-and-swap, range scans and
// client sessions that make retried writes apply exactly once.
//
// A Store covers a key range [Start, End). Every write is checked against
// the range when it is applied, so a write that reaches a shard after the
// shard was split is rejected with CodeWrongShard by every replica in the
// same way.
package kv

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"github.com/integral0909/halyard/internal/codec"
)

// Code is the outcome of a command.
type Code uint8

// Result codes. The numeric values are part of the wire protocol.
const (
	CodeOK Code = iota
	CodeNotFound
	CodeCASFailed
	CodeWrongShard
	CodeStale
	CodeBadRequest
)

func (c Code) String() string {
	switch c {
	case CodeOK:
		return "ok"
	case CodeNotFound:
		return "not found"
	case CodeCASFailed:
		return "compare failed"
	case CodeWrongShard:
		return "wrong shard"
	case CodeStale:
		return "stale request"
	case CodeBadRequest:
		return "bad request"
	}
	return fmt.Sprintf("code(%d)", uint8(c))
}

// Op is a write operation.
type Op uint8

// Write operations.
const (
	OpNoop Op = iota
	OpPut
	OpDelete
	OpCAS
	OpSplit
)

// Command is a write submitted through Raft.
type Command struct {
	Op    Op
	Key   []byte
	Value []byte
	// Expect is the value a CAS compares with. If ExpectAbsent is set the
	// CAS succeeds only when the key does not exist.
	Expect       []byte
	ExpectAbsent bool
	// ClientID and Seq identify the request for deduplication. A zero
	// ClientID disables it.
	ClientID uint64
	Seq      uint64
	// NewGroup is the group that takes over [Key, End) on a split.
	NewGroup uint64
}

// Encode serializes the command.
func (c *Command) Encode(w *codec.Writer) {
	w.Byte(byte(c.Op))
	w.Bytes(c.Key)
	w.Bytes(c.Value)
	w.Bytes(c.Expect)
	w.Bool(c.ExpectAbsent)
	w.Uvarint(c.ClientID)
	w.Uvarint(c.Seq)
	w.Uvarint(c.NewGroup)
}

// DecodeCommand reads a command.
func DecodeCommand(r *codec.Reader) (Command, error) {
	c := Command{
		Op: Op(r.Byte()), Key: r.Bytes(), Value: r.Bytes(), Expect: r.Bytes(),
		ExpectAbsent: r.Bool(), ClientID: r.Uvarint(), Seq: r.Uvarint(), NewGroup: r.Uvarint(),
	}
	return c, r.Err()
}

// Result is the outcome of a write.
type Result struct {
	Code Code
	// Value is the current value after a failed CAS.
	Value []byte
	// Version is the key's version after the write (or the current
	// version after a failed CAS).
	Version uint64
	// Existed tells whether the key existed before the write.
	Existed bool
}

func (r *Result) encode(w *codec.Writer) {
	w.Byte(byte(r.Code))
	w.Bytes(r.Value)
	w.Uvarint(r.Version)
	w.Bool(r.Existed)
}

func decodeResult(r *codec.Reader) Result {
	return Result{Code: Code(r.Byte()), Value: r.Bytes(), Version: r.Uvarint(), Existed: r.Bool()}
}

type session struct {
	seq       uint64
	lastIndex uint64
	result    Result
}

// MaxSessions bounds the session table. When it is full, the session that
// was used least recently (by log index) is dropped. The choice depends
// only on the log, so all replicas drop the same one.
const MaxSessions = 4096

// Store is the state of one shard.
type Store struct {
	start, end []byte // end == nil means unbounded
	epoch      uint64
	data       tree
	sessions   map[uint64]*session
	applied    uint64
}

// New returns an empty store covering [start, end).
func New(start, end []byte, epoch uint64) *Store {
	return &Store{start: start, end: end, epoch: epoch, sessions: map[uint64]*session{}}
}

// Range returns the key range and the epoch. The epoch increases on every
// split.
func (s *Store) Range() (start, end []byte, epoch uint64) { return s.start, s.end, s.epoch }

// Contains reports whether key is in the store's range.
func (s *Store) Contains(key []byte) bool {
	return bytes.Compare(key, s.start) >= 0 && (s.end == nil || bytes.Compare(key, s.end) < 0)
}

// Len returns the number of keys.
func (s *Store) Len() int { return s.data.size }

// Applied returns the index of the last applied command.
func (s *Store) Applied() uint64 { return s.applied }

// ApplyResult is the outcome of applying a log entry.
type ApplyResult struct {
	Result
	// Split is set when the command split the store: it holds the right
	// half, which becomes the initial state of group NewGroup.
	Split    *Store
	NewGroup uint64
}

// Apply executes a command at log index index.
func (s *Store) Apply(index uint64, cmd *Command) ApplyResult {
	s.applied = index
	if cmd.ClientID != 0 {
		if sess := s.sessions[cmd.ClientID]; sess != nil && cmd.Seq <= sess.seq {
			if cmd.Seq == sess.seq {
				// A retry of a request that was already applied:
				// return the saved result without applying again.
				sess.lastIndex = index
				return ApplyResult{Result: sess.result}
			}
			return ApplyResult{Result: Result{Code: CodeStale}}
		}
	}
	res := s.execute(index, cmd)
	if cmd.ClientID != 0 {
		s.sessions[cmd.ClientID] = &session{seq: cmd.Seq, lastIndex: index, result: res.Result}
		if len(s.sessions) > MaxSessions {
			s.evictSession()
		}
	}
	return res
}

func (s *Store) evictSession() {
	var victim uint64
	var oldest uint64 = ^uint64(0)
	for id, sess := range s.sessions {
		if sess.lastIndex < oldest || (sess.lastIndex == oldest && id < victim) {
			oldest = sess.lastIndex
			victim = id
		}
	}
	delete(s.sessions, victim)
}

func (s *Store) execute(index uint64, cmd *Command) ApplyResult {
	switch cmd.Op {
	case OpNoop:
		return ApplyResult{}
	case OpPut, OpDelete, OpCAS:
		if !s.Contains(cmd.Key) {
			return ApplyResult{Result: Result{Code: CodeWrongShard}}
		}
	}
	switch cmd.Op {
	case OpPut:
		return ApplyResult{Result: s.put(index, cmd.Key, cmd.Value)}
	case OpDelete:
		existed := s.data.delete(cmd.Key)
		return ApplyResult{Result: Result{Code: CodeOK, Existed: existed}}
	case OpCAS:
		cur := s.data.get(cmd.Key)
		ok := false
		if cmd.ExpectAbsent {
			ok = cur == nil
		} else {
			ok = cur != nil && bytes.Equal(cur.Value, cmd.Expect)
		}
		if !ok {
			res := Result{Code: CodeCASFailed}
			if cur != nil {
				res.Value = append([]byte(nil), cur.Value...)
				res.Version = cur.Version
				res.Existed = true
			}
			return ApplyResult{Result: res}
		}
		return ApplyResult{Result: s.put(index, cmd.Key, cmd.Value)}
	case OpSplit:
		return s.split(cmd)
	}
	return ApplyResult{Result: Result{Code: CodeBadRequest}}
}

func (s *Store) put(index uint64, key, value []byte) Result {
	it := Item{Key: append([]byte(nil), key...), Value: append([]byte(nil), value...), Version: 1, ModIndex: index}
	existed := false
	if cur := s.data.get(key); cur != nil {
		it.Version = cur.Version + 1
		existed = true
	}
	s.data.put(it)
	return Result{Code: CodeOK, Version: it.Version, Existed: existed}
}

func (s *Store) split(cmd *Command) ApplyResult {
	key := cmd.Key
	if s.end != nil && bytes.Equal(key, s.end) {
		// Already split here (a retried split): nothing to do.
		return ApplyResult{Result: Result{Code: CodeOK}}
	}
	if bytes.Compare(key, s.start) <= 0 || !s.Contains(key) || cmd.NewGroup == 0 {
		return ApplyResult{Result: Result{Code: CodeBadRequest}}
	}
	right := &Store{
		start:    append([]byte(nil), key...),
		end:      s.end,
		epoch:    s.epoch + 1,
		data:     *s.data.splitAt(key),
		sessions: make(map[uint64]*session, len(s.sessions)),
		applied:  s.applied,
	}
	// Both halves keep every session so that a retry routed to either
	// half is still deduplicated.
	for id, sess := range s.sessions {
		c := *sess
		right.sessions[id] = &c
	}
	s.end = append([]byte(nil), key...)
	s.epoch++
	return ApplyResult{Result: Result{Code: CodeOK}, Split: right, NewGroup: cmd.NewGroup}
}

// Get returns the item for key, or nil.
func (s *Store) Get(key []byte) *Item {
	it := s.data.get(key)
	if it == nil {
		return nil
	}
	c := *it
	return &c
}

// Scan returns up to limit items with start <= key < end, clipped to the
// store's range. A limit of 0 means no limit.
func (s *Store) Scan(start, end []byte, limit int) []Item {
	if bytes.Compare(start, s.start) < 0 {
		start = s.start
	}
	if s.end != nil && (end == nil || bytes.Compare(end, s.end) > 0) {
		end = s.end
	}
	var out []Item
	s.data.ascend(start, end, func(it *Item) bool {
		out = append(out, *it)
		return limit == 0 || len(out) < limit
	})
	return out
}

// Snapshot encodes the whole store.
func (s *Store) Snapshot() []byte {
	w := codec.NewWriter(64 + s.data.size*32)
	w.Byte(1) // format version
	w.Bytes(s.start)
	w.Bool(s.end != nil)
	w.Bytes(s.end)
	w.Uvarint(s.epoch)
	w.Uvarint(s.applied)
	w.Uvarint(uint64(s.data.size))
	s.data.ascend(nil, nil, func(it *Item) bool {
		w.Bytes(it.Key)
		w.Bytes(it.Value)
		w.Uvarint(it.Version)
		w.Uvarint(it.ModIndex)
		return true
	})
	ids := make([]uint64, 0, len(s.sessions))
	for id := range s.sessions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	w.Uvarint(uint64(len(ids)))
	for _, id := range ids {
		sess := s.sessions[id]
		w.Uvarint(id)
		w.Uvarint(sess.seq)
		w.Uvarint(sess.lastIndex)
		sess.result.encode(w)
	}
	return w.Buf
}

// Restore decodes a snapshot produced by Snapshot.
func Restore(data []byte) (*Store, error) {
	r := codec.NewReader(data)
	if v := r.Byte(); v != 1 {
		return nil, fmt.Errorf("kv: unknown snapshot version %d", v)
	}
	s := &Store{sessions: map[uint64]*session{}}
	s.start = r.Bytes()
	hasEnd := r.Bool()
	s.end = r.Bytes()
	if hasEnd && s.end == nil {
		s.end = []byte{}
	}
	if !hasEnd {
		s.end = nil
	}
	s.epoch = r.Uvarint()
	s.applied = r.Uvarint()
	n := r.Uvarint()
	if n > uint64(r.Len()) {
		return nil, errors.New("kv: corrupt snapshot")
	}
	for i := uint64(0); i < n; i++ {
		it := Item{Key: r.Bytes(), Value: r.Bytes(), Version: r.Uvarint(), ModIndex: r.Uvarint()}
		if r.Err() != nil {
			return nil, r.Err()
		}
		s.data.put(it)
	}
	m := r.Uvarint()
	for i := uint64(0); i < m && r.Err() == nil; i++ {
		id := r.Uvarint()
		sess := &session{seq: r.Uvarint(), lastIndex: r.Uvarint()}
		sess.result = decodeResult(r)
		s.sessions[id] = sess
	}
	if r.Err() != nil {
		return nil, r.Err()
	}
	return s, nil
}

// SetApplied records the applied index (used after restoring a snapshot).
func (s *Store) SetApplied(i uint64) { s.applied = i }

// Sessions returns the number of client sessions.
func (s *Store) Sessions() int { return len(s.sessions) }
