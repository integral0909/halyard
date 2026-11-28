# halyard internals

This document explains how halyard works, layer by layer. It is meant for
people who want to read or change the code.

## Overview

A halyard cluster is a set of nodes. Each node runs one process with one
`node.Host`. The key space is cut into ranges called shards. Each shard is
its own Raft group with (usually) three replicas on three nodes. One more
Raft group, the controller (group 1), stores the shard map: which ranges
exist and which nodes hold them.

```
 client ──► node 1 ──┬── group 1 (controller)   replicas on 1, 2, 3
                     ├── group 2 ["", "m")      replicas on 1, 2, 3
                     └── group 3 ["m", +inf)    replicas on 1, 3, 4
```

A request goes to the leader of the shard that owns its key. Writes go
through that shard's Raft log. Reads use ReadIndex on that shard's leader.

## The Raft library (`raft/`)

The Raft code is a pure state machine. It does not read the clock, touch
the disk or open sockets. The caller gives it:

- `Tick()` calls, one per tick of a logical clock,
- `Step(msg)` calls with messages from other nodes,
- proposals (`Propose`, `ProposeConfChange`, `ReadIndex`, `TransferLeadership`).

It answers with a `Ready` value: entries and a hard state to persist,
a snapshot to install, messages to send, committed entries to apply and
finished read requests. The caller must persist first, then send, then
apply, then call `Advance`. Persisting before sending is what makes votes
and acknowledgements safe across crashes.

The design follows etcd's raft library. The main rules:

- **Elections.** A follower that hears nothing for a randomized election
  timeout (between `ElectionTick` and twice that) starts an election. The
  randomness comes from a seeded `math/rand` source, so a node is fully
  deterministic given its seed.
- **Pre-vote.** Before a real election a node asks "would you vote for
  me?" without raising its term. A node that was cut off cannot win a
  pre-vote, so it does not force the healthy leader to step down when it
  comes back.
- **Check-quorum and leader lease.** A leader that has not heard from a
  majority within an election timeout steps down. Followers that heard
  from a leader recently ignore vote requests. Leadership transfer marks
  its vote request so that it skips this check.
- **Log replication.** Each follower has a progress record: `Match`,
  `Next` and a mode (probe, replicate, snapshot). In replicate mode the
  leader streams appends, bounded by an in-flight window.
- **Fast backtracking.** When a follower rejects an append, it returns a
  hint: the largest index at or below the probe whose term is at or below
  the leader's term at that index, and that term. The leader then skips
  every entry of its own log with a larger term. A divergent tail is
  usually fixed in one or two round trips instead of one per entry. See
  `findConflictByTerm` in `raft/log.go`.
- **Commit rule.** The leader advances the commit index to the highest
  index stored on a majority, but only if that entry is from the current
  term (section 5.4.2 of the Raft paper). A new leader appends an empty
  entry so it can commit older entries indirectly. `TestFigure8` builds
  the paper's Figure 8 and checks both halves of the argument.
- **Snapshots.** When a follower needs entries that were compacted, the
  leader sends its latest snapshot (`MsgSnap`). The follower installs it
  and continues from there.
- **Membership changes.** halyard uses single-server changes: add a
  learner, promote a learner to voter, remove a member. Only one change
  may be in flight: the leader refuses a new change until the previous
  one is applied. A change takes effect when it is applied (as in etcd),
  not when it is appended. A node with unapplied configuration changes in
  its committed log does not campaign. Joint consensus is not
  implemented.
- **Leadership transfer.** The leader stops accepting proposals, brings
  the target up to date, then sends `MsgTimeoutNow`. The target starts an
  election at once. If the transfer does not finish within an election
  timeout, it is abandoned.
- **ReadIndex.** To serve a linearizable read, the leader records its
  commit index, sends a heartbeat round, and waits for a majority to
  answer. The read can then be served once the state machine has applied
  up to the recorded index. A leader that has not yet committed an entry
  in its own term refuses read requests, because it does not yet know the
  real commit index.

## Storage (`wal/`, `vfs/`)

Each Raft group on a node has a directory with two parts.

**The write-ahead log** (`wal/`) is a series of segment files,
`0000000000000001.wal`, `0000000000000002.wal`, and so on. A segment is a
sequence of records:

```
+------------+------------+--------+-----------+
| length u32 | crc32c u32 | type   | payload   |
+------------+------------+--------+-----------+
```

The CRC covers the type byte and the payload. Record types are log entry,
hard state (term, vote, commit) and snapshot marker. When a segment grows
past its size limit, it is synced and closed, a new segment is created,
the directory is synced, and the new segment starts with the current hard
state and the latest snapshot marker. This makes every segment
self-contained for those two values, so old segments can be deleted once
a snapshot covers their entries.

On open, every segment is read in order. Entries are replayed with Raft's
overwrite rule: an entry at index i replaces the entry at i and everything
after it. If a bad record is found in the last segment (short header,
impossible length, wrong checksum), it is treated as a torn write: the
file is truncated at the end of the last good record. A bad record in an
older segment is reported as corruption, because older segments were
fully synced before the next one was started.

The **fsync policy** is `SyncAlways` by default: every `Ready` that has new
entries or a new term or vote is synced before any message that depends
on it is sent. `SyncNever` exists for benchmarks only.

**Snapshot files** (`snap/`) are named `<term>-<index>.snap` and contain a
CRC32C, a length and the encoded snapshot. They are written to a
temporary file, synced, renamed into place, and the directory is synced.
A crash leaves either the old set of files or the new one. Load picks the
newest file that passes its checksum, so a damaged newest file falls back
to the previous one. Two files are kept.

**Recovery** (`wal.OpenStore`) loads the newest snapshot, replays the WAL
on top of it into an in-memory log (`raft.MemoryStorage`) and restores the
hard state. If the crash came after a snapshot file was written but before
the hard state that goes with it, the commit index and term are raised to
the snapshot's.

**The filesystem interface** (`vfs/`) has two implementations. `vfs.OS`
is the real filesystem. `vfs.MemFS` is in memory and tracks, for every
file, the bytes written and the bytes as of the last sync, and for every
directory, the names as of the last directory sync. `Crash` throws away
everything that is not durable. Options keep a random prefix of the
unsynced tail (a disk may write back some dirty pages) and corrupt the
last bytes of what is kept (a torn write).

## The shard state machine (`kv/`)

A shard's state is an ordered map stored in a treap. Node priorities are
a hash of the key, so the tree's shape depends only on its contents and is
the same on every replica. Each key has a value, a version (number of
writes since the key was created) and the log index of its last write.

Commands are put, delete, compare-and-swap (on the current value, or on
absence) and split. Every write is checked against the shard's range when
it is applied. A write that arrives after a split moved its key away is
rejected with "wrong shard" by every replica in the same way.

**Client sessions** make retries safe. A write carries a client ID and a
sequence number. For each client the store keeps the last sequence number
it applied and that write's result. A write with the same number returns
the saved result without running again; a write with a lower number is
rejected as stale. A client therefore has one write in flight at a time
and retries it with the same number until it gets an answer. The session
table is bounded; when it is full, the session used least recently (by
log index) is dropped, which is the same choice on every replica.

## Sharding (`meta/`, `node/`)

**The controller** is Raft group 1. Its state is the node table, the list
of shard descriptors and the next free group ID. A descriptor holds the
range `[start, end)`, an epoch, the index of the last membership change
and the voters and learners.

**Reports.** Every shard leader periodically sends its descriptor to the
controller. The controller keeps a descriptor if it is newer than the one
it has: higher epoch, or the same epoch and a higher membership-change
index. Stale descriptors that are fully covered by newer ones are
dropped. Lookups pick, among the descriptors whose range contains the
key, the one with the highest epoch. This works because a split gives
both halves a higher epoch than the parent had.

**Splits** go through the shard's own log. The leader asks the controller
for a new group ID, then proposes a split command with the split key and
the new ID. Every replica applies it at the same log index: it cuts its
tree in two, keeps the left part, and creates the new group with the right
part as its initial snapshot (at a fixed log position, index 10, term 5),
with the same members. Both halves keep a copy of the session table, so a
retry that lands on either half is still deduplicated. Because every
replica builds the new group from the same state at the same point in the
log, the new group's replicas start identical. If a node falls so far
behind that it gets a snapshot of the parent from after the split, it
learns about the new group from the new group's own messages: it creates
an empty replica and receives a snapshot from the new group's leader. If
such an empty replica already voted, its term and vote are kept when the
split later initializes it, so it cannot vote twice in a term.

**Moving a replica** is driven by the shard leader as a small job:

1. ask the target node to create an empty replica,
2. add the target as a learner, wait until it has caught up,
3. promote it to voter,
4. remove the source. If the source is the current leader, it first hands
   leadership to the target and tells the client to retry; the new leader
   finishes the job.

Each step looks at the current configuration, so a move that was cut
short continues where it stopped when the client sends it again. A node
that applies its own removal deletes the replica's data and records a
tombstone, so late messages do not bring the replica back. A replica that
is removed while cut off never applies its removal; the host notices that
it has had no leader for a while, asks the controller, and deletes the
replica if the controller's descriptor no longer lists the node.

**Routing.** Clients cache the shard map. They send a request to the
cached leader of the key's shard, or to a member if no leader is known.
A node that is not the leader answers "not leader" with a hint. A node
whose shard no longer owns the key answers "wrong shard"; the client
fetches a fresh map and tries again.

## The host and the network (`node/`, `transport/`, `wire/`)

`node.Host` owns all Raft groups of a node. It is single-threaded. Every
input (a tick, an envelope from another node, a client request) is
handled to completion, and then `Process` runs every group's `Ready`:
persist, send, apply, answer requests. Messages to the same node are
batched into one envelope.

Each proposal carries the proposing node's ID and a proposal ID. When an
entry is applied on the node that proposed it, the waiting request is
answered, but only if the entry's bytes are exactly the ones proposed.
Proposal IDs also start at a random base on every start. Both rules exist
because an entry proposed before a crash can commit after the restart;
the simulator found a run where such an entry answered a new, unrelated
request.

The TCP server (`transport/`) runs the host on one goroutine. Network
goroutines decode frames and pass them to the host goroutine through a
channel. The loop takes every input that is already waiting before it
calls `Process`, so many concurrent writes end up in one `Ready` and share
one fsync.

The protocol (`wire/`) is a 4-byte little-endian length followed by an
envelope. An envelope is a hello, a batch of Raft messages, a request or a
response. The first frame on a connection is a hello that says which node
is calling, or that the caller is a client.

## Deterministic simulation (`sim/`)

The simulator runs a whole cluster in one process and one goroutine. It
keeps a priority queue of events ordered by virtual time. The pieces:

- **Clock.** Each node ticks on its own schedule. Tick lengths differ by
  up to a configured drift, and nodes start with a random phase.
- **Network.** Each envelope is encoded, given a random delay (which also
  reorders messages), and may be dropped or duplicated. Partitions split
  the nodes into sides that cannot talk. Messages to a node that
  restarted since they were sent are lost, like data on a broken TCP
  connection.
- **Disk.** Each node has its own `MemFS`. A crash keeps only durable data,
  optionally with a torn tail.
- **Faults.** A nemesis crashes and restarts nodes, isolates nodes,
  splits the cluster into two random sides, and in some runs crashes every
  node at once (power loss).
- **Clients.** Simulated clients run a random workload of gets, puts,
  deletes and compare-and-swaps on a few keys. They route and retry like
  the real client. Each operation is recorded with its call and return
  times. An operation whose client gave up is recorded with an unknown
  result and no return time. An admin client issues splits and replica
  moves during the run.

Everything random comes from one seeded source, and every map that the
code iterates over is iterated in sorted order. The same seed therefore
gives the same run, event for event. `TestSimDeterministic` checks this by
running a seed twice and comparing the histories and counters.

At the end of a run the nemesis stops, the network heals, all nodes are
restarted and the cluster runs quietly so outstanding operations finish.
Then three checks run:

1. the history must be linearizable,
2. replicas of a shard that applied the same log prefix must hold the
   same state,
3. no node may have hit a broken invariant (a panic).

## Linearizability checker (`linearize/`)

The checker implements the algorithm of Wing and Gong with the
improvements described by Lowe and used by Porcupine. The history is
turned into a list of call and return events sorted by time. The search
walks the list; at a call it tries to apply the operation to the model
state, and at a return whose call was not applied yet it backtracks. A
cache of (set of applied operations, model state) pairs skips states that
were already explored. Operations with unknown results may take effect at
any point after their call, or not at all.

The key-value model splits the history by key and checks each key alone.
This is valid because every operation touches one key and linearizability
is a local property.

The checker has its own tests: hand-written histories that are and are
not linearizable (stale reads, lost writes, reads that go back in time,
two absent-CAS that both succeed, and more), random linearizable
histories, and random histories with one read corrupted. Two simulation
tests check the whole pipeline: with ReadIndex turned off and reads sent
to random replicas, the checker finds a violation; with fsync turned off
and power loss enabled, the run fails.
