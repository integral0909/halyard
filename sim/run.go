package sim

import (
	"bytes"
	"fmt"
	"hash/fnv"
	"sort"
	"strings"
	"time"

	"github.com/integral0909/halyard/linearize"
	"github.com/integral0909/halyard/meta"
	"github.com/integral0909/halyard/wal"
	"github.com/integral0909/halyard/wire"
)

// Small segments so that runs exercise segment rotation and release.
var defaultWAL = wal.Options{SegmentSize: 32 << 10}

// Workload describes a simulation run.
type Workload struct {
	Clients    int
	Keys       int
	DurationMs int64
	// QuietMs is the time after the workload, with faults healed, for
	// outstanding operations to finish and replicas to converge.
	QuietMs int64
	// Faults enables the nemesis: crashes, restarts and partitions.
	Faults bool
	// Splits is the number of shard splits issued during the run.
	Splits int
	// Moves is the number of replica moves issued during the run (needs
	// more nodes than replicas).
	Moves int
	// ReadAnyReplica sends reads to random replicas instead of leaders.
	ReadAnyReplica bool
	// MaxDown is the most nodes the nemesis keeps crashed at once
	// (default 1).
	MaxDown int
	// PowerLoss lets the nemesis crash every node at the same moment.
	PowerLoss bool
}

func (w *Workload) fill() {
	if w.Clients == 0 {
		w.Clients = 4
	}
	if w.Keys == 0 {
		w.Keys = 6
	}
	if w.DurationMs == 0 {
		w.DurationMs = 6000
	}
	if w.QuietMs == 0 {
		w.QuietMs = 6000
	}
	if w.MaxDown == 0 {
		w.MaxDown = 1
	}
}

// Report is the outcome of a run.
type Report struct {
	Seed        int64
	History     []linearize.Operation
	Result      linearize.Result
	Info        *linearize.Info
	Stats       Stats
	Completed   int
	Unknown     int
	ClientErrs  []string
	Divergence  []string
	AdminLog    []string
	Splits      int
	Moves       int
	CheckTime   time.Duration
	Fingerprint uint64
	// Panic is set if a node hit a broken invariant and panicked.
	Panic string
}

// OK reports whether the run found no problem.
func (r *Report) OK() bool {
	return r.Panic == "" && r.Result == linearize.Ok && len(r.ClientErrs) == 0 && len(r.Divergence) == 0
}

// Summary describes the run in one line.
func (r *Report) Summary() string {
	s := r.Stats
	return fmt.Sprintf("seed=%d ops=%d unknown=%d result=%s splits=%d moves=%d crashes=%d partitions=%d msgs=%d dropped=%d leader-changes=%d snaps-sent=%d snaps-taken=%d torn-bytes=%d check=%v",
		r.Seed, r.Completed, r.Unknown, r.Result, r.Splits, r.Moves, s.Crashes, s.Partitions, s.Sent, s.Dropped,
		s.LeaderChanges, s.SnapshotsSent, s.SnapshotsTaken, s.TornBytes, r.CheckTime.Round(time.Millisecond))
}

// Failure describes what went wrong, for a test log.
func (r *Report) Failure() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n", r.Summary())
	if r.Panic != "" {
		fmt.Fprintf(&b, "panic: %s\n", r.Panic)
	}
	for _, e := range r.ClientErrs {
		fmt.Fprintf(&b, "client error: %s\n", e)
	}
	for _, d := range r.Divergence {
		fmt.Fprintf(&b, "divergence: %s\n", d)
	}
	if r.Info != nil {
		b.WriteString(r.Info.Format(linearize.DescribeKV))
	}
	return b.String()
}

// Run executes a workload against a fresh cluster and checks the result.
// A panic inside a node (a broken invariant) ends the run and is
// reported in Report.Panic.
func Run(opts Options, w Workload) (rep *Report, err error) {
	w.fill()
	c, err := New(opts)
	if err != nil {
		return nil, err
	}
	rep = &Report{Seed: opts.Seed}
	defer func() {
		if p := recover(); p != nil {
			rep.Panic = fmt.Sprint(p)
			rep.Stats = c.Stats
			err = nil
		}
	}()
	keys := make([]string, w.Keys)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%d", i)
	}
	// Let the cluster elect leaders before the clients start.
	c.RunFor(500)
	stopAt := c.now + w.DurationMs
	var clients []*Client
	for i := 0; i < w.Clients; i++ {
		cl := c.newClient(i, uint64(1000+i))
		cl.Keys = keys
		cl.NextOp = RandomOp
		cl.ReadAnyReplica = w.ReadAnyReplica
		cl.Start(stopAt)
		clients = append(clients, cl)
	}
	admin := c.newClient(-1, 999)
	admin.GiveUpMs = 6000
	c.scheduleAdmin(admin, w, keys, stopAt, rep)
	if w.Faults {
		c.scheduleNemesis(stopAt, w.MaxDown, w.PowerLoss)
	}
	c.RunUntil(stopAt)
	// Heal everything and let the system settle.
	c.Heal()
	for _, id := range c.NodeIDs() {
		if err := c.Restart(id); err != nil {
			return nil, err
		}
	}
	c.RunFor(w.QuietMs)
	for _, cl := range clients {
		rep.Completed += cl.Completed
		rep.Unknown += cl.Unknown
		rep.ClientErrs = append(rep.ClientErrs, cl.ErrorLog...)
	}
	rep.History = c.history.Ops
	c.CollectMetrics()
	rep.Stats = c.Stats
	rep.Divergence = c.checkReplicas()
	start := time.Now()
	rep.Result, rep.Info = linearize.Check(linearize.KVModel, rep.History, 60*time.Second)
	rep.CheckTime = time.Since(start)
	rep.Fingerprint = fingerprint(rep.History)
	return rep, nil
}

func fingerprint(h []linearize.Operation) uint64 {
	f := fnv.New64a()
	for _, op := range h {
		fmt.Fprintf(f, "%d|%d|%d|%v|%v;", op.ClientID, op.Call, op.Return, op.Input, op.Output)
	}
	return f.Sum64()
}

// scheduleNemesis injects faults at random times until stopAt: crashes
// of single nodes (restarted later), partitions (healed later) and, if
// enabled, a power loss that crashes every node at once.
func (c *Cluster) scheduleNemesis(stopAt int64, maxDown int, powerLoss bool) {
	var step func()
	down := map[uint64]bool{}
	restartLater := func(id uint64) {
		c.after(200+c.rng.Int63n(1500), func() {
			_ = c.Restart(id)
			delete(down, id)
		})
	}
	step = func() {
		if c.now >= stopAt {
			return
		}
		ids := c.NodeIDs()
		switch c.rng.Intn(5) {
		case 0, 1:
			if len(down) < maxDown {
				id := ids[c.rng.Intn(len(ids))]
				if !down[id] {
					c.Crash(id)
					down[id] = true
					restartLater(id)
				}
			}
		case 2:
			// Isolate one node.
			id := ids[c.rng.Intn(len(ids))]
			var rest []uint64
			for _, o := range ids {
				if o != id {
					rest = append(rest, o)
				}
			}
			c.Partition([]uint64{id}, rest)
			c.after(200+c.rng.Int63n(1500), c.Heal)
		case 3:
			// A random two-way split.
			perm := c.rng.Perm(len(ids))
			cut := 1 + c.rng.Intn(len(ids)-1)
			var a, b []uint64
			for i, p := range perm {
				if i < cut {
					a = append(a, ids[p])
				} else {
					b = append(b, ids[p])
				}
			}
			c.Partition(a, b)
			c.after(200+c.rng.Int63n(1500), c.Heal)
		case 4:
			if powerLoss && len(down) == 0 && c.rng.Intn(3) == 0 {
				c.opts.Logf("t=%d power loss", c.now)
				for _, id := range ids {
					c.Crash(id)
					down[id] = true
				}
				c.after(100+c.rng.Int63n(500), func() {
					for _, id := range ids {
						_ = c.Restart(id)
						delete(down, id)
					}
				})
			}
		}
		c.after(300+c.rng.Int63n(900), step)
	}
	c.after(200+c.rng.Int63n(500), step)
}

// scheduleAdmin issues splits and replica moves at random times.
func (c *Cluster) scheduleAdmin(admin *Client, w Workload, keys []string, stopAt int64, rep *Report) {
	type action struct {
		at  int64
		run func(done func())
	}
	var actions []action
	span := w.DurationMs
	splitKeys := append([]string(nil), keys...)
	c.rng.Shuffle(len(splitKeys), func(i, j int) { splitKeys[i], splitKeys[j] = splitKeys[j], splitKeys[i] })
	for i := 0; i < w.Splits && i < len(splitKeys); i++ {
		key := splitKeys[i]
		if key == "k0" {
			continue
		}
		actions = append(actions, action{at: c.now + c.rng.Int63n(span), run: func(done func()) {
			admin.Run(&Op{Admin: wire.OpSplit, AdminKey: []byte(key), OnDone: func(resp *wire.Response) {
				rep.AdminLog = append(rep.AdminLog, fmt.Sprintf("t=%d split %s: %s %s", c.now, key, resp.Code, resp.Err))
				if resp.Code == wire.CodeOK {
					rep.Splits++
				}
				done()
			}})
		}})
	}
	for i := 0; i < w.Moves; i++ {
		actions = append(actions, action{at: c.now + c.rng.Int63n(span), run: func(done func()) {
			c.planMove(admin, rep, done)
		}})
	}
	sort.Slice(actions, func(i, j int) bool { return actions[i].at < actions[j].at })
	// Run actions one after another: the admin client does one thing at
	// a time.
	var runNext func(i int)
	runNext = func(i int) {
		if i >= len(actions) {
			return
		}
		a := actions[i]
		delay := max(a.at-c.now, 1)
		c.after(delay, func() { a.run(func() { c.after(1, func() { runNext(i + 1) }) }) })
	}
	runNext(0)
}

// planMove picks a data group and moves one of its replicas to a node
// that does not have one. The choice uses the admin client's shard map.
func (c *Cluster) planMove(admin *Client, rep *Report, done func()) {
	// Make sure the admin client has a fresh map: fetch it through a
	// harmless lookup by running a no-op on a key.
	admin.hasMap = false
	admin.Run(&Op{Admin: wire.OpStatus, AdminKey: []byte("k0"), OnDone: func(*wire.Response) {
		m := admin.smap
		if len(m.Shards) == 0 {
			done()
			return
		}
		d := m.Shards[c.rng.Intn(len(m.Shards))]
		var free []uint64
		for _, id := range c.NodeIDs() {
			if !containsID(d.Voters, id) && !containsID(d.Learners, id) && !c.wasRemoved(d.ID, id) {
				free = append(free, id)
			}
		}
		if len(free) == 0 || len(d.Voters) == 0 {
			done()
			return
		}
		to := free[c.rng.Intn(len(free))]
		from := d.Voters[c.rng.Intn(len(d.Voters))]
		key := d.Start
		if key == nil {
			key = []byte{}
		}
		var attempt func(n int)
		attempt = func(n int) {
			admin.Run(&Op{Admin: wire.OpMove, AdminKey: key, From: from, To: to, OnDone: func(resp *wire.Response) {
				rep.AdminLog = append(rep.AdminLog, fmt.Sprintf("t=%d move group %d %d->%d: %s %s", c.now, d.ID, from, to, resp.Code, resp.Err))
				if resp.Code == wire.CodeOK {
					rep.Moves++
					c.markRemoved(d.ID, from)
					done()
					return
				}
				if n < 5 && (resp.Code == wire.CodeNotLeader || resp.Code == wire.CodeTimeout) {
					c.after(100, func() { attempt(n + 1) })
					return
				}
				done()
			}})
		}
		attempt(0)
	}})
}

func (c *Cluster) wasRemoved(group, nodeID uint64) bool {
	return c.removed[[2]uint64{group, nodeID}]
}

func (c *Cluster) markRemoved(group, nodeID uint64) {
	if c.removed == nil {
		c.removed = map[[2]uint64]bool{}
	}
	c.removed[[2]uint64{group, nodeID}] = true
}

func containsID(ids []uint64, id uint64) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// checkReplicas compares replicas of every data group: replicas that have
// applied the same log prefix must hold identical state.
func (c *Cluster) checkReplicas() []string {
	var problems []string
	groups := map[uint64]bool{}
	for _, id := range c.NodeIDs() {
		h := c.Host(id)
		if h == nil {
			continue
		}
		for _, g := range h.Status().Groups {
			if g.ID != meta.ControllerGroup {
				groups[g.ID] = true
			}
		}
	}
	var ids []uint64
	for g := range groups {
		ids = append(ids, g)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, g := range ids {
		byApplied := map[uint64][]byte{}
		holder := map[uint64]uint64{}
		for _, id := range c.NodeIDs() {
			h := c.Host(id)
			if h == nil {
				continue
			}
			digest, applied, ok := h.DataDigest(g)
			if !ok {
				continue
			}
			if prev, seen := byApplied[applied]; seen {
				if !bytes.Equal(prev, digest) {
					problems = append(problems, fmt.Sprintf("group %d: nodes %d and %d differ at applied index %d", g, holder[applied], id, applied))
				}
			} else {
				byApplied[applied] = digest
				holder[applied] = id
			}
		}
	}
	return problems
}
