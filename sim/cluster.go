// Package sim runs whole halyard clusters inside one process with a
// simulated network, clock and disk, all driven by one seeded random
// source. Nothing in a run depends on wall-clock time or goroutine
// scheduling, so a failing seed replays exactly.
//
// The network delays, drops, duplicates and reorders messages and can be
// partitioned. Each node has its own MemFS; a crash keeps only synced data
// (optionally with a torn, partly written tail). Each node's clock ticks
// at a slightly different rate. Simulated clients run a random workload
// and record a history that is checked for linearizability.
package sim

import (
	"container/heap"
	"fmt"
	"math/rand"
	"sort"

	"github.com/integral0909/halyard/internal/codec"
	"github.com/integral0909/halyard/node"
	"github.com/integral0909/halyard/vfs"
	"github.com/integral0909/halyard/wire"
)

// Options configure a simulation.
type Options struct {
	Seed  int64
	Nodes int
	// Bootstrap is the initial membership; default is the first three
	// nodes (or all, if fewer).
	Bootstrap []uint64
	// TickMs is the nominal tick length in virtual milliseconds.
	TickMs int64
	// ClockDrift is the maximum relative deviation of a node's tick
	// length from TickMs (0.1 = 10%).
	ClockDrift float64
	// Network.
	MinDelayMs, MaxDelayMs int64
	DropProb, DupProb      float64
	// Crash controls what survives a crash.
	Crash vfs.CrashOptions
	// Host is applied to every node's config.
	Host func(*node.Config)
	// Logf receives a trace of faults; nil discards it.
	Logf func(format string, args ...any)
}

func (o *Options) fill() {
	if o.Nodes == 0 {
		o.Nodes = 3
	}
	if len(o.Bootstrap) == 0 {
		for i := 1; i <= min(3, o.Nodes); i++ {
			o.Bootstrap = append(o.Bootstrap, uint64(i))
		}
	}
	if o.TickMs == 0 {
		o.TickMs = 10
	}
	if o.MaxDelayMs == 0 {
		o.MinDelayMs, o.MaxDelayMs = 1, 15
	}
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
}

// Cluster is a simulated cluster.
type Cluster struct {
	opts Options
	rng  *rand.Rand
	now  int64

	nodes   map[uint64]*simNode
	clients map[uint64]*Client
	events  eventQueue
	seq     uint64

	// side maps a node to its partition side; nodes on different sides
	// cannot talk. Empty means fully connected.
	side map[uint64]int

	history History
	removed map[[2]uint64]bool

	Stats Stats
}

// Stats counts what happened in a run.
type Stats struct {
	Sent, Dropped, Duplicated, Delivered int
	Crashes, Partitions, Restarts        int
	// Totals of node metrics, summed over every incarnation.
	TornBytes                                       int64
	SnapshotsSent, SnapshotsApplied, SnapshotsTaken int
	LeaderChanges, SplitGroups, Destroyed           int
}

func (s *Stats) add(m node.Metrics) {
	s.TornBytes += m.TornBytes
	s.SnapshotsSent += m.SnapshotsSent
	s.SnapshotsApplied += m.SnapshotsApplied
	s.SnapshotsTaken += m.SnapshotsTaken
	s.LeaderChanges += m.LeaderChanges
	s.SplitGroups += m.Splits
	s.Destroyed += m.Destroyed
}

// CollectMetrics adds the metrics of running nodes to Stats. Crashed
// nodes add theirs when they crash.
func (c *Cluster) CollectMetrics() {
	for _, id := range c.NodeIDs() {
		if n := c.nodes[id]; n.up {
			c.Stats.add(n.host.Metrics)
			n.host.Metrics = node.Metrics{}
		}
	}
}

type simNode struct {
	id          uint64
	fs          *vfs.MemFS
	host        *node.Host
	up          bool
	incarnation int
	tickMs      int64
	seed        int64
}

type event struct {
	at  int64
	seq uint64
	fn  func()
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

// New creates and starts a cluster.
func New(opts Options) (*Cluster, error) {
	opts.fill()
	c := &Cluster{
		opts:    opts,
		rng:     rand.New(rand.NewSource(opts.Seed)),
		nodes:   map[uint64]*simNode{},
		clients: map[uint64]*Client{},
		side:    map[uint64]int{},
	}
	for i := 1; i <= opts.Nodes; i++ {
		id := uint64(i)
		drift := 1 + opts.ClockDrift*(2*c.rng.Float64()-1)
		n := &simNode{id: id, fs: vfs.NewMemFS(), tickMs: max(1, int64(float64(opts.TickMs)*drift)), seed: c.rng.Int63()}
		c.nodes[id] = n
	}
	for _, id := range c.NodeIDs() {
		if err := c.start(id); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// Now returns the virtual time in milliseconds.
func (c *Cluster) Now() int64 { return c.now }

// Rand returns the cluster's random source.
func (c *Cluster) Rand() *rand.Rand { return c.rng }

// NodeIDs returns node IDs in order.
func (c *Cluster) NodeIDs() []uint64 {
	ids := make([]uint64, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// Host returns the running host of a node, or nil if it is down.
func (c *Cluster) Host(id uint64) *node.Host {
	n := c.nodes[id]
	if n == nil || !n.up {
		return nil
	}
	return n.host
}

// Up reports whether a node is running.
func (c *Cluster) Up(id uint64) bool { return c.nodes[id] != nil && c.nodes[id].up }

func (c *Cluster) peers() map[uint64]string {
	p := map[uint64]string{}
	for id := range c.nodes {
		p[id] = fmt.Sprintf("sim-node-%d", id)
	}
	return p
}

func (c *Cluster) start(id uint64) error {
	n := c.nodes[id]
	n.incarnation++
	cfg := node.Config{
		ID:        id,
		DataDir:   "/data",
		FS:        n.fs,
		Peers:     c.peers(),
		Bootstrap: c.opts.Bootstrap,
		Seed:      n.seed + int64(n.incarnation),
		WAL:       defaultWAL,
	}
	if c.opts.Host != nil {
		c.opts.Host(&cfg)
	}
	h, err := node.NewHost(cfg, &transport{c: c, from: id, inc: n.incarnation})
	if err != nil {
		return err
	}
	n.host = h
	n.up = true
	inc := n.incarnation
	// Random phase so nodes do not tick in lockstep.
	c.after(c.rng.Int63n(n.tickMs)+1, func() { c.tick(id, inc) })
	return nil
}

func (c *Cluster) tick(id uint64, inc int) {
	n := c.nodes[id]
	if !n.up || n.incarnation != inc {
		return
	}
	n.host.Tick()
	c.after(n.tickMs, func() { c.tick(id, inc) })
}

// Crash stops a node and throws away what was not durable.
func (c *Cluster) Crash(id uint64) {
	n := c.nodes[id]
	if !n.up {
		return
	}
	c.opts.Logf("t=%d crash node %d", c.now, id)
	// Mark the node down first so nothing it does while closing reaches
	// the network.
	n.up = false
	n.host.Close()
	c.Stats.add(n.host.Metrics)
	n.host = nil
	n.fs.Crash(c.rng, c.opts.Crash)
	c.Stats.Crashes++
}

// Restart starts a crashed node from its disk.
func (c *Cluster) Restart(id uint64) error {
	n := c.nodes[id]
	if n.up {
		return nil
	}
	c.opts.Logf("t=%d restart node %d", c.now, id)
	c.Stats.Restarts++
	return c.start(id)
}

// Partition splits the nodes into sides; nodes on different sides cannot
// exchange messages. Clients can still reach every node.
func (c *Cluster) Partition(sides ...[]uint64) {
	c.side = map[uint64]int{}
	for i, s := range sides {
		for _, id := range s {
			c.side[id] = i + 1
		}
	}
	c.opts.Logf("t=%d partition %v", c.now, sides)
	c.Stats.Partitions++
}

// Heal removes all partitions.
func (c *Cluster) Heal() {
	if len(c.side) > 0 {
		c.opts.Logf("t=%d heal", c.now)
	}
	c.side = map[uint64]int{}
}

func (c *Cluster) connected(a, b uint64) bool {
	if len(c.side) == 0 {
		return true
	}
	return c.side[a] == c.side[b]
}

func (c *Cluster) after(delay int64, fn func()) {
	c.seq++
	heap.Push(&c.events, &event{at: c.now + delay, seq: c.seq, fn: fn})
}

func (c *Cluster) delay() int64 {
	return c.opts.MinDelayMs + c.rng.Int63n(c.opts.MaxDelayMs-c.opts.MinDelayMs+1)
}

// RunFor processes events for d virtual milliseconds.
func (c *Cluster) RunFor(d int64) { c.RunUntil(c.now + d) }

// RunUntil processes events until virtual time t.
func (c *Cluster) RunUntil(t int64) {
	for c.events.Len() > 0 && c.events[0].at <= t {
		e := heap.Pop(&c.events).(*event)
		c.now = e.at
		e.fn()
	}
	c.now = t
}

// RunWhile runs until cond is false or the time limit passes. It returns
// whether cond became false.
func (c *Cluster) RunWhile(limit int64, cond func() bool) bool {
	end := c.now + limit
	for cond() {
		if c.now >= end {
			return false
		}
		c.RunFor(10)
	}
	return true
}

type transport struct {
	c    *Cluster
	from uint64
	inc  int
}

// Send implements node.Transport. Envelopes are encoded and decoded so
// that the run exercises the real wire format and shares no memory
// between nodes.
func (t *transport) Send(to uint64, env *wire.Envelope) {
	c := t.c
	src := c.nodes[t.from]
	if !src.up || src.incarnation != t.inc {
		return
	}
	c.Stats.Sent++
	if !c.connected(t.from, to) || c.rng.Float64() < c.opts.DropProb {
		c.Stats.Dropped++
		return
	}
	w := codec.NewWriter(256)
	env.Encode(w)
	data := w.Buf
	copies := 1
	if c.rng.Float64() < c.opts.DupProb {
		copies = 2
		c.Stats.Duplicated++
	}
	dst := c.nodes[to]
	if dst == nil {
		if cl := c.clients[to]; cl != nil {
			// Responses to internal calls never go to clients.
			return
		}
		return
	}
	dstInc := dst.incarnation
	from := t.from
	for i := 0; i < copies; i++ {
		c.after(c.delay(), func() {
			// A message to a node that restarted since it was sent is
			// lost, like data on a broken TCP connection.
			if !dst.up || dst.incarnation != dstInc || !c.connected(from, to) {
				c.Stats.Dropped++
				return
			}
			e, err := wire.DecodeEnvelope(data)
			if err != nil {
				panic(fmt.Sprintf("sim: undecodable envelope: %v", err))
			}
			c.Stats.Delivered++
			dst.host.HandleEnvelope(e)
		})
	}
}

// sendRequest delivers a client request to a node after a network delay
// and routes the response back the same way.
func (c *Cluster) sendRequest(cl *Client, to uint64, req *wire.Request, onResp func(*wire.Response)) {
	if c.rng.Float64() < c.opts.DropProb {
		return
	}
	w := codec.NewWriter(64)
	req.Encode(w)
	data := w.Buf
	dst := c.nodes[to]
	if dst == nil {
		return
	}
	inc := dst.incarnation
	c.after(c.delay(), func() {
		if !dst.up || dst.incarnation != inc {
			return
		}
		r := wire.DecodeRequest(codec.NewReader(data))
		dst.host.HandleRequest(r, func(resp *wire.Response) {
			if !dst.up || dst.incarnation != inc || c.rng.Float64() < c.opts.DropProb {
				return
			}
			rw := codec.NewWriter(64)
			resp.Encode(rw)
			rdata := rw.Buf
			c.after(c.delay(), func() {
				onResp(wire.DecodeResponse(codec.NewReader(rdata)))
			})
		})
	})
}
