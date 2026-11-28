# halyard

halyard is a sharded, replicated key-value store written in Go. Keys are
split into ranges, and each range (a shard) is its own Raft group, so one
node runs many Raft groups at once. A separate Raft group, the controller,
keeps the shard map. halyard supports get, put, delete, compare-and-swap
and range scans, with per-key versions and exactly-once retries for
writes. Reads and writes are linearizable. The Raft library, the
write-ahead log, the network protocol and the client are all part of this
repository and use only the Go standard library. Most of the test suite
runs whole clusters inside a deterministic simulator and checks the
recorded histories with a linearizability checker.

## Quick start

You need Go 1.22 or newer.

```sh
git clone https://github.com/integral0909/halyard
cd halyard
scripts/cluster.sh start        # builds bin/halyard, starts 3 nodes on 127.0.0.1:7001-7003
bin/halyard put greeting hello
bin/halyard get greeting
bin/halyard status
scripts/cluster.sh stop         # or "clean" to also delete the data in .cluster/
```

The same targets are in the Makefile: `make cluster-start`,
`make cluster-stop`, `make cluster-clean`.

To start a node by hand:

```sh
bin/halyard server --id 1 --data ./data/n1 \
  --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

A node whose data directory is empty and whose ID is in `--bootstrap`
(default: every peer) creates the initial cluster state. All bootstrap
nodes build the same state, so they can be started in any order.

## CLI

```
halyard server  --id N --listen ADDR --peers ID=ADDR,... --data DIR [--bootstrap IDS]
halyard get     KEY
halyard put     KEY VALUE
halyard del     KEY
halyard cas     [--absent] KEY EXPECTED NEW
halyard scan    [--limit N] [START [END]]
halyard split   KEY
halyard move    KEY FROM-NODE TO-NODE
halyard status
halyard bench   [--clients N] [--duration D] [--reads F] [--keys N] [--value-size N]
```

Client commands find the cluster through `--addrs host:port,...`, the
`HALYARD_ADDRS` variable, or the default `127.0.0.1:7001-7003`.

- `get` prints the value and its version. It exits with status 3 if the
  key does not exist.
- `cas KEY EXPECTED NEW` sets the key only if its value is `EXPECTED`;
  `cas --absent KEY NEW` only if the key does not exist. A failed compare
  exits with status 4 and prints the current value.
- `scan` lists keys in `[START, END)` across all shards.
- `split KEY` splits the shard that holds `KEY` so that a new shard
  starts at `KEY`.
- `move KEY FROM TO` moves the replica of the shard holding `KEY` from
  node `FROM` to node `TO`.
- `status` prints the shard map and the state of every group on every
  node.

Example session:

```
$ bin/halyard put zebra z
ok (version 1)
$ bin/halyard split m
ok (new shard 3 starts at "m")
$ bin/halyard status
shard map version 4
  shard 2    ["", "m")  epoch 2  voters [1 2 3]
  shard 3    ["m", +inf)  epoch 2  voters [1 2 3]
...
```

## Architecture

```
            client library / CLI
     (shard map cache, leader hints, retries)
                     │  length-prefixed binary frames over TCP
                     ▼
 ┌──────────────── node process ─────────────────┐
 │ transport: TCP listener, peer connections,    │
 │            one goroutine runs the host        │
 │ ───────────────────────────────────────────── │
 │ node.Host (multi-raft)                        │
 │   ┌─────────────┐ ┌──────────┐ ┌──────────┐   │
 │   │ group 1     │ │ group 2  │ │ group 3  │   │
 │   │ controller  │ │ ["", m)  │ │ [m, +inf)│   │
 │   │ (shard map) │ │ kv store │ │ kv store │   │
 │   └──────┬──────┘ └────┬─────┘ └────┬─────┘   │
 │          │  raft state machine (per group)    │
 │          ▼             ▼            ▼         │
 │        wal + snapshots per group (vfs)        │
 └───────────────────────────────────────────────┘
          ▲ Raft messages to the other nodes ▲

 sim: the same node.Host on a simulated network, clock and disk
```

| Package | What it does |
|---|---|
| `raft` | Raft as a pure state machine: elections with pre-vote and check-quorum, log replication with fast backtracking, snapshots, single-server membership changes with learners, leadership transfer, ReadIndex |
| `wal` | Segmented write-ahead log with CRC32C records and torn-write recovery; atomic snapshot files; recovery of a group's log |
| `vfs` | Filesystem interface; `OS` and `MemFS` (crash-modeling, in memory) |
| `kv` | Shard state machine: ordered treap, versions, CAS, scans, splits, client sessions |
| `meta` | Shard map and the controller state machine |
| `node` | Multi-raft host: request routing, proposals, ReadIndex reads, splits, replica moves, shard reports, replica garbage collection |
| `wire` | Binary protocol: frames, envelopes, requests, responses |
| `transport` | TCP server that drives a host; peer connections |
| `client` | Go client with routing, leader discovery, retries and timeouts |
| `cmd/halyard` | CLI and server binary |
| `sim` | Deterministic cluster simulator, simulated clients and fault injection |
| `linearize` | Linearizability checker and key-value model |

[docs/internals.md](docs/internals.md) explains the design in more detail.

## How correctness is tested

Run everything with `make test` (or `go test ./...`), with the race
detector with `make race`, and the long simulation with
`make sim-long SEEDS=1000`.

**Deterministic simulation.** The `sim` package runs a whole cluster in one
process. A seeded random source drives the network (delay, reordering,
drops, duplicates, partitions), each node's clock (ticks drift by up to
20% between nodes) and each node's disk (`MemFS`: a crash keeps only
synced data, optionally with a partly written, corrupted tail). A nemesis
crashes and restarts nodes, isolates nodes, splits the cluster in two
and, in some runs, crashes every node at once. An admin client splits
shards and moves replicas while the faults happen. Simulated clients run
gets, puts, deletes and CAS on a few hot keys and record every operation.

At the end of a run the faults stop and the cluster settles. Then the
run fails if the history is not linearizable, if two replicas that
applied the same log prefix hold different state, or if any node hit a
broken invariant. A failing run prints its seed; it replays exactly with
`HALYARD_SEED_BASE=<seed> HALYARD_SEEDS=1 go test -run TestSim ./sim/`.
`TestSimDeterministic` checks that a seed always produces the same run.

The number of seeds per simulation test is set with `HALYARD_SEEDS`. The
default run uses 5 to 30 seeds per test (105 seeded runs in all) and takes
about 3 seconds, or about 30 to 45 seconds with `-race`. A longer run of
2,000 seeds for each of the seven seeded tests (seeds 1000-2999, 14,000
runs, about 5 minutes) found one bug: an entry proposed before a crash
could answer a new request after the restart (see `TestSimRegressions`
and the commit that fixed it). After the fix, the same 14,000 runs pass.

**Linearizability checker.** `linearize` implements the Wing and Gong
search with Lowe's memoization, as in Porcupine, and splits key-value
histories by key. Its tests include histories that must be rejected:
stale reads, lost writes, reads that go back in time, two absent-CAS that
both succeed, and others.

**Checking the checks.** Two simulation tests make the system wrong on
purpose and expect a failure. With ReadIndex turned off and reads sent to
random replicas, the checker finds a stale read. With fsync turned off and
power loss enabled, the run fails.

**Other tests.** Raft rule tests based on the paper (the RequestVote and
AppendEntries receiver rules of Figure 2, the log repair cases of
Figure 7, the commit rule of Figure 8), pre-vote, check-quorum,
leadership transfer, ReadIndex, snapshots and membership changes. WAL
tests cover reopen, overwrite, segment release, lost unsynced writes,
torn tails (also on the real filesystem), corruption of old segments and
200 rounds of random crashes. End-to-end tests start clusters over
localhost TCP, run every operation, split a shard, run concurrent CAS
increments, stop and restart a leader, and move a replica.

## Performance

Measured on an Apple M1 laptop (8 cores) running macOS, with a local
3-node cluster started by `scripts/cluster.sh` (all nodes and the
benchmark on the same machine, 10 ms ticks) and `halyard bench`, which
runs N clients that each do one operation at a time on 10,000 keys with
100-byte values. Each workload ran for 5 or 10 seconds, twice, on a fresh
cluster each time. The tables give the range of the two runs.

With fsync on (the default). On macOS, Go's `File.Sync` issues
`F_FULLFSYNC`, which takes several milliseconds on this machine, and a
write waits for the leader's and a follower's sync:

| Workload | Throughput | p50 latency | p99 latency |
|---|---|---|---|
| 1 client, 50% reads | 159-173 ops/s | reads 0.2 ms, writes 11 ms | reads 4-7 ms, writes 20-27 ms |
| 32 clients, 50% reads | 801-830 ops/s | 40-42 ms | 57-68 ms |
| 64 clients, writes only | 1,306-1,467 ops/s | 43-44 ms | 75-143 ms |

With `--unsafe-no-fsync` (the log is written but never synced; this is
not safe and is shown only to separate disk cost from the rest):

| Workload | Throughput | p50 latency | p99 latency |
|---|---|---|---|
| 1 client, 50% reads | 4,943-5,299 ops/s | 0.12-0.21 ms | 0.3-1.5 ms |
| 32 clients, 50% reads | 29,923-31,849 ops/s | 0.8-0.9 ms | 2.9-4.1 ms |
| 64 clients, writes only | 28,341-33,416 ops/s | 1.5-1.7 ms | 17-19 ms |

The numbers show that the disk sync dominates. Each group syncs its own
log file, and the host loop is single-threaded, so reads wait behind
syncs when the cluster is busy. To reproduce: `make cluster-start`, then
`bin/halyard bench --clients 32 --duration 10s --reads 0.5`.

## Status

halyard is a working system with a thorough test suite, but it has not
run in production. Known limits:

- Membership changes are single-server (add learner, promote, remove).
  Joint consensus is not implemented.
- The controller group's members are fixed at bootstrap; only data
  shards can be moved.
- The list of nodes and their addresses is static (`--peers`).
- A node that was removed from a shard cannot be added back to that same
  shard (its replica ID is retired).
- Shards are split by hand (`halyard split`); there is no automatic
  splitting or rebalancing.
- Shards are never merged.
- Scans across several shards are not a single snapshot.
- Snapshots are sent in one message and held in memory.

## Roadmap

1. Transactions across shards (two-phase commit on top of the shard
   groups).
2. Follower reads with leader leases, to serve reads without a heartbeat
   round.
3. Automatic splitting and rebalancing based on shard size and load.
4. Joint consensus, and moving the controller's replicas.
5. Streaming snapshots in chunks, and a dynamic node list.

## License

MIT. See [LICENSE](LICENSE).
