package sim

import (
	"os"
	"strconv"
	"testing"

	"github.com/integral0909/halyard/linearize"
	"github.com/integral0909/halyard/node"
	"github.com/integral0909/halyard/vfs"
	"github.com/integral0909/halyard/wal"
)

// seeds returns how many seeds to run: def by default, or HALYARD_SEEDS.
func seeds(t *testing.T, def int) int {
	if s := os.Getenv("HALYARD_SEEDS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n <= 0 {
			t.Fatalf("bad HALYARD_SEEDS %q", s)
		}
		return n
	}
	if testing.Short() {
		return max(1, def/4)
	}
	return def
}

func seedBase() int64 {
	if s := os.Getenv("HALYARD_SEED_BASE"); s != "" {
		n, _ := strconv.ParseInt(s, 10, 64)
		return n
	}
	return 1
}

func runSeeds(t *testing.T, name string, n int, mk func(seed int64) (Options, Workload)) {
	t.Helper()
	base := seedBase()
	for i := 0; i < n; i++ {
		seed := base + int64(i)
		opts, w := mk(seed)
		rep, err := Run(opts, w)
		if err != nil {
			t.Fatalf("%s seed %d: %v", name, seed, err)
		}
		t.Logf("%s %s", name, rep.Summary())
		if !rep.OK() {
			for _, l := range rep.AdminLog {
				t.Log(l)
			}
			t.Fatalf("%s failed; replay with HALYARD_SEED_BASE=%d HALYARD_SEEDS=1\n%s", name, seed, rep.Failure())
		}
		if rep.Completed == 0 {
			t.Fatalf("%s seed %d: no operations completed", name, seed)
		}
	}
}

func TestSimNoFaults(t *testing.T) {
	runSeeds(t, "nofaults", seeds(t, 5), func(seed int64) (Options, Workload) {
		return Options{Seed: seed}, Workload{DurationMs: 3000}
	})
}

func TestSimLossyNetwork(t *testing.T) {
	runSeeds(t, "lossy", seeds(t, 10), func(seed int64) (Options, Workload) {
		return Options{Seed: seed, DropProb: 0.05, DupProb: 0.05, MaxDelayMs: 40, MinDelayMs: 1, ClockDrift: 0.1},
			Workload{DurationMs: 4000}
	})
}

func TestSimCrashesAndPartitions(t *testing.T) {
	runSeeds(t, "faults", seeds(t, 30), func(seed int64) (Options, Workload) {
		return Options{
				Seed: seed, DropProb: 0.02, DupProb: 0.02, MaxDelayMs: 25, MinDelayMs: 1, ClockDrift: 0.1,
				Crash: vfs.CrashOptions{KeepUnsynced: true, TornProb: 0.5},
				Host:  func(c *node.Config) { c.SnapshotEntries = 200; c.CatchUpEntries = 20 },
			},
			Workload{DurationMs: 6000, Faults: true}
	})
}

func TestSimFiveNodes(t *testing.T) {
	runSeeds(t, "five", seeds(t, 10), func(seed int64) (Options, Workload) {
		return Options{
				Seed: seed, Nodes: 5, Bootstrap: []uint64{1, 2, 3, 4, 5}, DropProb: 0.02, MaxDelayMs: 20, MinDelayMs: 1,
				Crash: vfs.CrashOptions{KeepUnsynced: true, TornProb: 0.5},
			},
			Workload{DurationMs: 5000, Faults: true}
	})
}

func TestSimSplitsUnderFaults(t *testing.T) {
	runSeeds(t, "splits", seeds(t, 20), func(seed int64) (Options, Workload) {
		return Options{
				Seed: seed, DropProb: 0.02, MaxDelayMs: 20, MinDelayMs: 1, ClockDrift: 0.05,
				Crash: vfs.CrashOptions{KeepUnsynced: true, TornProb: 0.3},
				Host:  func(c *node.Config) { c.SnapshotEntries = 150; c.CatchUpEntries = 10 },
			},
			Workload{DurationMs: 7000, Faults: true, Splits: 3}
	})
}

func TestSimReplicaMoves(t *testing.T) {
	runSeeds(t, "moves", seeds(t, 15), func(seed int64) (Options, Workload) {
		return Options{
				Seed: seed, Nodes: 5, DropProb: 0.01, MaxDelayMs: 15, MinDelayMs: 1,
				Crash: vfs.CrashOptions{KeepUnsynced: true, TornProb: 0.3},
				Host:  func(c *node.Config) { c.SnapshotEntries = 150; c.CatchUpEntries = 10 },
			},
			Workload{DurationMs: 8000, Faults: true, Splits: 2, Moves: 3}
	})
}

// TestSimDeterministic runs the same seed twice and checks that the runs
// are identical.
func TestSimDeterministic(t *testing.T) {
	mk := func() (*Report, error) {
		return Run(Options{Seed: 77, DropProb: 0.05, DupProb: 0.05, MaxDelayMs: 30, ClockDrift: 0.1,
			Crash: vfs.CrashOptions{KeepUnsynced: true, TornProb: 0.5}},
			Workload{DurationMs: 3000, Faults: true, Splits: 1})
	}
	a, err := mk()
	if err != nil {
		t.Fatal(err)
	}
	b, err := mk()
	if err != nil {
		t.Fatal(err)
	}
	if a.Fingerprint != b.Fingerprint || a.Stats != b.Stats || len(a.History) != len(b.History) {
		t.Fatalf("same seed gave different runs:\n%s\n%s", a.Summary(), b.Summary())
	}
}

// TestSimCatchesStaleReads turns off ReadIndex (reads are served from
// whatever replica the client reaches) and checks that the simulation
// and the checker find a linearizability violation.
func TestSimCatchesStaleReads(t *testing.T) {
	found := false
	for seed := int64(1); seed <= 20 && !found; seed++ {
		rep, err := Run(Options{
			Seed: seed, MaxDelayMs: 30, MinDelayMs: 1,
			Host: func(c *node.Config) { c.UnsafeLocalReads = true },
		}, Workload{DurationMs: 4000, Faults: true, ReadAnyReplica: true, Clients: 5, Keys: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Result == linearize.Illegal {
			t.Logf("seed %d: violation found as expected: %s", seed, rep.Summary())
			found = true
		}
	}
	if !found {
		t.Fatalf("no violation found with unsafe reads in 20 seeds")
	}
}

// TestSimHarsh combines everything: five nodes, a lossy network, up to
// three nodes down at once, power loss of the whole cluster, frequent
// snapshots, splits and replica moves.
func TestSimHarsh(t *testing.T) {
	runSeeds(t, "harsh", seeds(t, 15), harsh)
}

func harsh(seed int64) (Options, Workload) {
	return Options{
			Seed: seed, Nodes: 5, DropProb: 0.1, DupProb: 0.1, MaxDelayMs: 60, MinDelayMs: 1, ClockDrift: 0.2,
			Crash: vfs.CrashOptions{KeepUnsynced: true, TornProb: 0.7},
			Host:  func(c *node.Config) { c.SnapshotEntries = 40; c.CatchUpEntries = 5; c.GCTicks = 100 },
		},
		Workload{DurationMs: 12000, Faults: true, Splits: 5, Moves: 4, Clients: 8, Keys: 8, MaxDown: 3, PowerLoss: true}
}

// TestSimRegressions replays seeds that once found bugs.
//
// Seed 1187 of the harsh workload: after two power losses, an entry
// proposed by a node before it crashed committed after the restart. Its
// proposal ID matched a new proposal from the restarted node (IDs started
// at zero on every start), so a client got the result of the wrong
// command and two absent-CAS operations both reported success. The fix
// changes the run, so this seed no longer takes the same path; the exact
// case is covered by TestStaleEntryDoesNotAnswerNewProposal in node.
func TestSimRegressions(t *testing.T) {
	for _, seed := range []int64{1187} {
		opts, w := harsh(seed)
		rep, err := Run(opts, w)
		if err != nil {
			t.Fatal(err)
		}
		if !rep.OK() {
			t.Fatalf("regression seed %d failed:\n%s", seed, rep.Failure())
		}
	}
}

// TestSimCatchesMissingFsync turns off fsync and checks that power loss
// makes the simulation fail: either the history is not linearizable or a
// node trips over a Raft invariant (a follower forgot entries it had
// acknowledged).
func TestSimCatchesMissingFsync(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		rep, err := Run(Options{Seed: seed, MaxDelayMs: 20, MinDelayMs: 1,
			Host: func(c *node.Config) { c.WAL.Sync = wal.SyncNever }},
			Workload{DurationMs: 6000, Faults: true, PowerLoss: true, MaxDown: 3})
		if err != nil {
			t.Fatal(err)
		}
		if !rep.OK() {
			t.Logf("seed %d: failure found as expected (panic=%q result=%s)", seed, rep.Panic, rep.Result)
			return
		}
	}
	t.Fatalf("no failure found without fsync in 20 seeds")
}
