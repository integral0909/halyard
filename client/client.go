// Package client is the Go client for halyard.
//
// The client keeps a copy of the shard map, sends each request to the
// leader of the shard that owns the key, follows "not leader" hints,
// refreshes the map on "wrong shard", and retries on timeouts. Writes
// carry a client ID and a sequence number; a retried write keeps its
// sequence number, so the cluster applies it at most once. Writes from
// one Client are therefore sent one at a time; use several Clients for
// parallel writes.
package client

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/integral0909/halyard/internal/codec"
	"github.com/integral0909/halyard/meta"
	"github.com/integral0909/halyard/wire"
)

// Config configures a client.
type Config struct {
	// Addrs are addresses of some nodes; the rest is learned from the
	// shard map.
	Addrs []string
	// Timeout bounds a whole operation including retries.
	Timeout time.Duration
	// AttemptTimeout bounds one request to one node.
	AttemptTimeout time.Duration
	// DialTimeout bounds connection setup.
	DialTimeout time.Duration
	// ClientID identifies the session. Zero picks a random ID.
	ClientID uint64
}

// Errors.
var (
	ErrTimeout    = errors.New("halyard: operation timed out")
	ErrNoNodes    = errors.New("halyard: no node addresses")
	ErrBadRequest = errors.New("halyard: bad request")
)

// Error is a failure reported by the cluster.
type Error struct {
	Code wire.Code
	Msg  string
}

func (e *Error) Error() string {
	if e.Msg == "" {
		return "halyard: " + e.Code.String()
	}
	return fmt.Sprintf("halyard: %s: %s", e.Code, e.Msg)
}

// Client talks to a cluster. It is safe for concurrent use.
type Client struct {
	cfg Config
	id  uint64

	mu      sync.Mutex
	conns   map[string]*conn
	smap    meta.ShardMap
	hasMap  bool
	leaders map[uint64]uint64
	rr      int

	writeMu sync.Mutex
	seq     uint64
}

// New creates a client. It does not connect until the first request.
func New(cfg Config) (*Client, error) {
	if len(cfg.Addrs) == 0 {
		return nil, ErrNoNodes
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.AttemptTimeout == 0 {
		cfg.AttemptTimeout = 2 * time.Second
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = time.Second
	}
	id := cfg.ClientID
	for id == 0 {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return nil, err
		}
		id = binary.LittleEndian.Uint64(b[:]) >> 1
	}
	return &Client{cfg: cfg, id: id, conns: map[string]*conn{}, leaders: map[uint64]uint64{}}, nil
}

// ID returns the session ID.
func (c *Client) ID() uint64 { return c.id }

// Close closes all connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for addr, cn := range c.conns {
		cn.close(errors.New("client closed"))
		delete(c.conns, addr)
	}
	return nil
}

// conn is one TCP connection with request multiplexing.
type conn struct {
	nc      net.Conn
	wmu     sync.Mutex
	w       *bufio.Writer
	mu      sync.Mutex
	pending map[uint64]chan *wire.Response
	nextID  uint64
	err     error
}

func dial(addr string, timeout time.Duration) (*conn, error) {
	nc, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	cn := &conn{nc: nc, w: bufio.NewWriter(nc), pending: map[uint64]chan *wire.Response{}}
	if err := wire.WriteFrame(cn.w, &wire.Envelope{Kind: wire.KindHello}); err != nil {
		nc.Close()
		return nil, err
	}
	if err := cn.w.Flush(); err != nil {
		nc.Close()
		return nil, err
	}
	go cn.readLoop()
	return cn, nil
}

func (cn *conn) readLoop() {
	r := bufio.NewReaderSize(cn.nc, 64<<10)
	for {
		env, err := wire.ReadFrame(r)
		if err != nil {
			cn.close(err)
			return
		}
		if env.Kind != wire.KindResponse {
			continue
		}
		cn.mu.Lock()
		ch := cn.pending[env.Resp.ID]
		delete(cn.pending, env.Resp.ID)
		cn.mu.Unlock()
		if ch != nil {
			ch <- env.Resp
		}
	}
}

func (cn *conn) close(err error) {
	cn.mu.Lock()
	if cn.err == nil {
		cn.err = err
	}
	pending := cn.pending
	cn.pending = map[uint64]chan *wire.Response{}
	cn.mu.Unlock()
	cn.nc.Close()
	for _, ch := range pending {
		close(ch)
	}
}

func (cn *conn) roundTrip(ctx context.Context, req *wire.Request) (*wire.Response, error) {
	ch := make(chan *wire.Response, 1)
	cn.mu.Lock()
	if cn.err != nil {
		err := cn.err
		cn.mu.Unlock()
		return nil, err
	}
	cn.nextID++
	id := cn.nextID
	cn.pending[id] = ch
	cn.mu.Unlock()
	r := *req
	r.ID = id
	cn.wmu.Lock()
	err := wire.WriteFrame(cn.w, &wire.Envelope{Kind: wire.KindRequest, Req: &r})
	if err == nil {
		err = cn.w.Flush()
	}
	cn.wmu.Unlock()
	if err != nil {
		cn.close(err)
		return nil, err
	}
	select {
	case resp, ok := <-ch:
		if !ok {
			return nil, errors.New("connection closed")
		}
		return resp, nil
	case <-ctx.Done():
		cn.mu.Lock()
		delete(cn.pending, id)
		cn.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (c *Client) getConn(addr string) (*conn, error) {
	c.mu.Lock()
	cn := c.conns[addr]
	c.mu.Unlock()
	if cn != nil {
		cn.mu.Lock()
		dead := cn.err != nil
		cn.mu.Unlock()
		if !dead {
			return cn, nil
		}
	}
	cn, err := dial(addr, c.cfg.DialTimeout)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if old := c.conns[addr]; old != nil && old != cn {
		old.mu.Lock()
		alive := old.err == nil
		old.mu.Unlock()
		if alive {
			c.mu.Unlock()
			cn.close(errors.New("duplicate"))
			return old, nil
		}
	}
	c.conns[addr] = cn
	c.mu.Unlock()
	return cn, nil
}

// Send sends one request to one address and returns the raw response.
func (c *Client) Send(ctx context.Context, addr string, req *wire.Request) (*wire.Response, error) {
	cn, err := c.getConn(addr)
	if err != nil {
		return nil, err
	}
	actx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
	defer cancel()
	return cn.roundTrip(actx, req)
}

// addrs returns every address known: the configured ones and those in
// the shard map.
func (c *Client) addrs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for _, a := range c.cfg.Addrs {
		if !seen[a] {
			seen[a] = true
			out = append(out, a)
		}
	}
	for _, n := range c.smap.Nodes {
		if n.Addr != "" && !seen[n.Addr] {
			seen[n.Addr] = true
			out = append(out, n.Addr)
		}
	}
	return out
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RefreshMap fetches the shard map from the controller leader.
func (c *Client) RefreshMap(ctx context.Context) error {
	addrs := c.addrs()
	var last error = ErrTimeout
	for round := 0; ; round++ {
		c.mu.Lock()
		hint := c.leaders[meta.ControllerGroup]
		hintAddr := c.smap.Addr(hint)
		c.mu.Unlock()
		order := addrs
		if hintAddr != "" {
			order = append([]string{hintAddr}, addrs...)
		}
		for _, addr := range order {
			resp, err := c.Send(ctx, addr, &wire.Request{Op: wire.OpShardMap})
			if err != nil {
				last = err
				if ctx.Err() != nil {
					return fmt.Errorf("%w: %v", ErrTimeout, last)
				}
				continue
			}
			if resp.Code == wire.CodeNotLeader {
				c.mu.Lock()
				c.leaders[meta.ControllerGroup] = resp.Leader
				c.mu.Unlock()
				last = &Error{Code: resp.Code, Msg: resp.Err}
				continue
			}
			if resp.Code != wire.CodeOK {
				last = &Error{Code: resp.Code, Msg: resp.Err}
				continue
			}
			m, err := meta.DecodeShardMap(codec.NewReader(resp.Payload))
			if err != nil {
				return err
			}
			c.mu.Lock()
			if !c.hasMap || m.Version >= c.smap.Version {
				c.smap = m
				c.hasMap = true
			}
			c.mu.Unlock()
			return nil
		}
		if err := sleepCtx(ctx, time.Duration(20*(round+1))*time.Millisecond); err != nil {
			return fmt.Errorf("%w: %v", ErrTimeout, last)
		}
	}
}

// ShardMap returns the client's current copy of the map, fetching it if
// needed.
func (c *Client) ShardMap(ctx context.Context) (meta.ShardMap, error) {
	c.mu.Lock()
	has := c.hasMap
	c.mu.Unlock()
	if !has {
		if err := c.RefreshMap(ctx); err != nil {
			return meta.ShardMap{}, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.smap.Clone(), nil
}

// route picks the shard and node for key.
func (c *Client) route(key []byte) (group uint64, addr string, leader uint64, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasMap {
		return 0, "", 0, false
	}
	d := c.smap.Lookup(key)
	if d == nil || len(d.Voters) == 0 {
		return 0, "", 0, false
	}
	target := c.leaders[d.ID]
	if target == 0 || c.smap.Addr(target) == "" {
		c.rr++
		target = d.Voters[c.rr%len(d.Voters)]
	}
	return d.ID, c.smap.Addr(target), target, true
}

// do sends req for key to the right leader, retrying until it gets a
// final answer or ctx ends.
func (c *Client) do(ctx context.Context, key []byte, req *wire.Request) (*wire.Response, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	var last error = ErrTimeout
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(min(attempt, 10)*10) * time.Millisecond
			if err := sleepCtx(ctx, backoff); err != nil {
				return nil, fmt.Errorf("%w: %v", ErrTimeout, last)
			}
		}
		group, addr, target, ok := c.route(key)
		if !ok {
			if err := c.RefreshMap(ctx); err != nil {
				return nil, err
			}
			continue
		}
		req.Group = group
		resp, err := c.Send(ctx, addr, req)
		if err != nil {
			last = err
			c.mu.Lock()
			delete(c.leaders, group)
			c.mu.Unlock()
			continue
		}
		switch resp.Code {
		case wire.CodeNotLeader:
			c.mu.Lock()
			if resp.Leader != 0 && resp.Leader != target {
				c.leaders[group] = resp.Leader
			} else {
				delete(c.leaders, group)
			}
			c.mu.Unlock()
			last = &Error{Code: resp.Code, Msg: resp.Err}
		case wire.CodeWrongShard:
			last = &Error{Code: resp.Code, Msg: resp.Err}
			if err := c.RefreshMap(ctx); err != nil {
				return nil, err
			}
		case wire.CodeTimeout, wire.CodeUnavailable:
			last = &Error{Code: resp.Code, Msg: resp.Err}
			c.mu.Lock()
			delete(c.leaders, group)
			c.mu.Unlock()
		default:
			c.mu.Lock()
			c.leaders[group] = target
			c.mu.Unlock()
			return resp, nil
		}
	}
}

// write runs a write with the next sequence number. Retries inside do
// keep the same number.
func (c *Client) write(ctx context.Context, key []byte, req *wire.Request) (*wire.Response, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.seq++
	req.ClientID = c.id
	req.Seq = c.seq
	return c.do(ctx, key, req)
}

func respErr(resp *wire.Response) error {
	switch resp.Code {
	case wire.CodeOK, wire.CodeNotFound, wire.CodeCASFailed:
		return nil
	}
	return &Error{Code: resp.Code, Msg: resp.Err}
}

// Get returns the value and version of key. found is false if the key
// does not exist.
func (c *Client) Get(ctx context.Context, key []byte) (value []byte, version uint64, found bool, err error) {
	resp, err := c.do(ctx, key, &wire.Request{Op: wire.OpGet, Key: key})
	if err != nil {
		return nil, 0, false, err
	}
	if err := respErr(resp); err != nil {
		return nil, 0, false, err
	}
	return resp.Value, resp.Version, resp.Code == wire.CodeOK, nil
}

// Put sets key to value and returns the key's new version.
func (c *Client) Put(ctx context.Context, key, value []byte) (uint64, error) {
	resp, err := c.write(ctx, key, &wire.Request{Op: wire.OpPut, Key: key, Value: value})
	if err != nil {
		return 0, err
	}
	return resp.Version, respErr(resp)
}

// Delete removes key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key []byte) (bool, error) {
	resp, err := c.write(ctx, key, &wire.Request{Op: wire.OpDelete, Key: key})
	if err != nil {
		return false, err
	}
	return resp.Existed, respErr(resp)
}

// CAS sets key to value if its current value equals expect (or, with
// absent set, if the key does not exist). It returns whether the swap
// happened and, if not, the current value.
func (c *Client) CAS(ctx context.Context, key, expect []byte, absent bool, value []byte) (ok bool, current []byte, err error) {
	resp, err := c.write(ctx, key, &wire.Request{Op: wire.OpCAS, Key: key, Expect: expect, ExpectAbsent: absent, Value: value})
	if err != nil {
		return false, nil, err
	}
	if err := respErr(resp); err != nil {
		return false, nil, err
	}
	return resp.Code == wire.CodeOK, resp.Value, nil
}

// KV is a key with its value and version.
type KV = wire.KV

// Scan returns up to limit keys in [start, end), in order, across shards.
// A nil end means no upper bound; a limit of 0 means no limit. Each shard
// is read at one point in time, but a scan over several shards is not a
// single snapshot.
func (c *Client) Scan(ctx context.Context, start, end []byte, limit int) ([]KV, error) {
	var out []KV
	pos := start
	if pos == nil {
		pos = []byte{}
	}
	for {
		if end != nil && bytes.Compare(pos, end) >= 0 {
			return out, nil
		}
		req := &wire.Request{Op: wire.OpScan, Key: pos, End: end}
		if limit > 0 {
			req.Limit = uint32(limit - len(out))
		}
		resp, err := c.do(ctx, pos, req)
		if err != nil {
			return out, err
		}
		if err := respErr(resp); err != nil {
			return out, err
		}
		out = append(out, resp.KVs...)
		if !resp.More || (limit > 0 && len(out) >= limit) {
			return out, nil
		}
		pos = resp.Value
	}
}

// Split splits the shard that holds key at key. It returns the new
// group's ID.
func (c *Client) Split(ctx context.Context, key []byte) (uint64, error) {
	resp, err := c.do(ctx, key, &wire.Request{Op: wire.OpSplit, Key: key})
	if err != nil {
		return 0, err
	}
	if err := respErr(resp); err != nil {
		return 0, err
	}
	_ = c.RefreshMap(ctx)
	return resp.Version, nil
}

// Move moves the replica of the shard holding key from node from to node
// to. It retries until the move is done or ctx ends.
func (c *Client) Move(ctx context.Context, key []byte, from, to uint64) error {
	ctx, cancel := context.WithTimeout(ctx, 4*c.cfg.Timeout)
	defer cancel()
	for attempt := 0; ; attempt++ {
		resp, err := c.do(ctx, key, &wire.Request{Op: wire.OpMove, Key: key, From: from, Node: to})
		if err == nil && resp.Code == wire.CodeOK {
			_ = c.RefreshMap(ctx)
			return nil
		}
		if err == nil {
			err = respErr(resp)
		}
		if ctx.Err() != nil {
			return err
		}
		if e, ok := err.(*Error); ok && e.Code != wire.CodeNotLeader && e.Code != wire.CodeTimeout && e.Code != wire.CodeUnavailable {
			return err
		}
		if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
			return err
		}
		_ = c.RefreshMap(ctx)
	}
}

// Status returns the status of the node at addr.
func (c *Client) Status(ctx context.Context, addr string) (wire.NodeStatus, error) {
	resp, err := c.Send(ctx, addr, &wire.Request{Op: wire.OpStatus})
	if err != nil {
		return wire.NodeStatus{}, err
	}
	if resp.Code != wire.CodeOK {
		return wire.NodeStatus{}, &Error{Code: resp.Code, Msg: resp.Err}
	}
	return wire.DecodeNodeStatus(resp.Payload)
}
