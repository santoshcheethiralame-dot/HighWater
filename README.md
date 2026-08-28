# highwater

Watching Couchbase's durability protocol from the inside, while breaking it from the outside.

> **Status: reproducing documented data loss, confirmed two ways.** The harness stands up a 3-node cluster, drives
> concurrent durable writes, and kills the majority *at the moment the disk queue shows writes
> acknowledged but not yet persisted*. At `majority` durability that loses acknowledged writes — 57
> in one run, and the history is **not linearizable**. At `persistToMajority`, none, and it is.
> ([finding 004](docs/findings/004-majority-loses-acknowledged-writes.md))
>
> Observing any of this required extending `gocbcore`, which could not see SyncWrites at all:
> [finding 001](docs/findings/001-gocbcore-cannot-observe-syncwrites.md).

---

## Why

Couchbase's documentation is unusually precise about where its durability guarantees stop:

- `persistToMajority` can still lose data — "if all majority nodes fail over before data replicates
  beyond the majority, durably written data can be lost."
- **Four** distinct situations produce an *ambiguous* outcome, where a write may or may not have
  committed: client timeout; a replica failing before the active confirms majority; the active
  failing during a pending SyncWrite; and the active vBucket relocating during rebalance.
- Auto-failover is documented to **refuse to run** when "failover would cause data loss with
  durable writes enabled."
- Majority is **2 nodes at both one and two replicas**. So with two replicas, a durable write is
  acknowledged by a *minority* of replicas.

Nobody has independently verified any of it. Couchbase is one of the very few major distributed
databases with **no published Jepsen analysis** — MongoDB has five; Cassandra, etcd, Redis, Scylla,
TiDB, CockroachDB and YugabyteDB all have one.

## How

Most chaos testing treats the database as a black box: hit it, see what breaks, infer the rest from
client responses. That misses the interesting half, because a client cannot distinguish "the write
was never prepared" from "the write was prepared and then aborted."

Couchbase does not require you to guess. A durable write reaches a DCP consumer as a **prepare**,
followed by either a **commit** or an **abort**:

```
prepare  seqno 41  key=order::7  level=majority
commit   prepared=41  commit=42          ← now durable and visible
```

Between those two messages the write is *pending*: it holds a sequence number, but readers are
still served the previous value. **That interval is exactly where all four documented ambiguous
outcomes live.** A client that times out, or whose node dies, inside that window genuinely cannot
know whether its write survived — but an observer watching the stream can.

Highwater tracks every prepare from arrival to resolution and correlates it against what the client
saw, while faults are injected underneath. That is the difference between running a chaos test
against a database and instrumenting its replication protocol.

Snapshot markers carry three related counters — `HighPreparedSeqNo`, `HighCompletedSeqNo` and
`MaxVisibleSeqNo` — but only on disk snapshots, where a resuming consumer needs them. Live
durability state is in the prepare and commit messages themselves.

## Two things about DCP that shape everything here

**DCP deduplicates.** Create A, create B, modify A, and a consumer receives seqnos 2 and 3 —
**seqno 1 is never sent.** From `kv_engine/docs/dcp/documentation/concepts.md`: snapshots "deduplicate
multiple versions of the key by keeping only the latest value." DCP is a state-convergence
mechanism, not a change log. Any design that assumes it observes every mutation is wrong.

**Snapshot boundaries are the consistency unit.** A consumer "must not publish a partial snapshot,"
because there never existed a point in time at which only part of it was true. This is why stream
resumption records the snapshot start and end alongside the sequence number — checkpointing
mid-snapshot produces a view of the data that never existed.

## Quickstart

```bash
./scripts/setup-wsl.sh     # Go, Docker Engine, tooling  (once)
./cluster.sh up            # 3-node cluster, 2 buckets   (~2 min first run)
make doctor                # verify end to end
```

`doctor` is the acceptance test:

```
✓ every node reachable           3/3 nodes answered
✓ cluster healthy                3 nodes, 8.0.2-5503-enterprise
✓ buckets configured             hw-r1(r=1,maj=2) hw-r2(r=2,maj=2) 128 vBuckets
✓ durable write (majority)       acked in 6ms
✓ DCP tap + SyncWrite counters   64 prepares -> 64 commits (0 aborts), slowest 6ms,
                                 0 pending, 0 orphans
```

The last check is the one that matters. It taps DCP first, *then* writes — order matters, because
streaming from seqno 0 serves a disk backfill of history whose SyncWrites settled long ago. It then
asserts that every durable write is seen as a prepare and resolved by a commit. If that passes, the
harness can watch the durability protocol run.

## Running a workload

```bash
./bin/highwater run -seed 42 -duration 30s -workers 8 -keys 16 -durability majority
```

Drives concurrent clients while tapping DCP, and writes both views of the same interval:

```
  6641 ops: 6633 ok, 0 fail, 8 indeterminate

  outcomes by class:
    request_canceled                 8

  protocol view:
    prepares            4325
    commits             4325
    aborts              0
    still pending       0
    orphan resolutions  0
```

The history is JSON Lines, so a run killed mid-flight still leaves everything up to that point
readable. Every write carries a globally unique increasing value, so a read can be traced to the
exact write that produced it — with opaque or repeated values a checker cannot tell which of
several concurrent writes a read observed.

**Three outcomes, not two.** An operation is `ok`, `fail`, or `info` (indeterminate). The
classification rule is deliberately asymmetric: anything not *positively known* to have failed is
recorded as indeterminate, including unrecognised errors. Calling an ambiguous result a failure
lets the checker assert a write did not happen — and if it did, the checker reports a violation
that never occurred. One error invents bugs, the other only misses them.

The `request_canceled` entries above are in-flight operations cut off when the run's own deadline
fired. They are genuinely indeterminate and are recorded as such rather than discarded.

A durability comparison falls straight out, same seed shape, same cluster:

| Level | Throughput |
|---|---|
| `majority` | 664 ops/sec |
| `persistToMajority` | 238 ops/sec |

## Breaking it

```bash
./bin/highwater run -seed 4004 -duration 50s -workers 10 -keys 12 \
    -durability majority -faults kill -every 12s -hold 9s
./bin/highwater check -seed 4004
```

Faults go through Docker's own API rather than tooling inside the container: `pause` uses the
cgroup freezer, `network disconnect` gives a real partition without needing `NET_ADMIN`. Both work
against the stock Couchbase image with nothing installed.

| Fault | Mechanism | Why it earns its place |
|---|---|---|
| `freeze` | cgroup freezer | The node keeps its TCP connections and cluster membership but answers nothing — Couchbase's documented "disk unresponsive but not returning errors" auto-failover trigger. A killed node can never show you this |
| `kill` | SIGKILL | No chance to flush. Tests whether an acknowledged write was *really* durable |
| `stop` | graceful shutdown | The contrast with `kill` is the point: anything surviving `stop` but not `kill` was only durable in memory |
| `partition` | network disconnect | The node keeps running and still believes it is in the cluster. Both sides make progress — the split-brain condition |

Faults are seeded and **always** recovered, including when a run is cancelled mid-fault: recovery
runs on a context detached from the parent, because a harness that leaves a cluster wedged is worse
than one that finds nothing.

### Result: the first decided invariant

*An acknowledged durable write must never be aborted.* Ten clients at `majority`, two node kills:

```
prepares 4934 -> commits 4888, aborts 45, still pending 1

aborted prepares: 45
  matched to a client write: 39  (39 indeterminate, 0 failed, 0 acknowledged)
  every aborted prepare was reported to its client as indeterminate or failed

no durability violations found
```

Every abort belonged to a write whose client had already been told the outcome was unknown. That is
Couchbase honouring its guarantee.

The join is **exact, not suggestive**. Every write carries a globally unique value and `DcpPrepare`
carries the payload, so an aborted prepare names the one client operation that issued it. An earlier
version joined on key alone — with ~600 acknowledged and ~11 indeterminate writes per key, an
indeterminate write nearby proves nothing about which one was aborted.

`check` reports the prepare accounting first and refuses to trust its own conclusions if
`commits + aborts + pending ≠ prepares`, because a shortfall means the tap lost messages rather
than that the server misbehaved.

## Design notes

**Magma at 128 vBuckets.** Couchstore is fixed at 1024 vBuckets on Linux; Magma can use 128 or
1024, and 128 is the default for new Enterprise 8.0 buckets. Magma at 128 needs only **100 MiB per
node** — the 1 GiB minimum applies only at 1024. So this choice gives 8× fewer DCP streams *and*
lower memory, which is what makes the whole thing run on a laptop.

**A probed subnet, not a fixed one.** Couchbase's cluster map hands clients the nodes' own
addresses, and a DCP client connects to every node directly rather than through one endpoint — so
those addresses must be reachable from wherever the harness runs. WSL2 puts its own `eth0` on a
`172.x` range that varies per machine, and a Docker network overlapping it is *silently*
unroutable: the longer host prefix wins and container traffic leaves via `eth0`. `cluster.sh`
therefore probes for a subnet with no conflicting on-link route and records the result in
`.highwater.env`, which the Go side reads. See
[finding 000](docs/findings/000-wsl-docker-subnet-collision.md).

**A patched `gocbcore`.** Carried by a `replace` directive, because the stock library cannot
observe SyncWrites at all. Four additive changes, detailed in
[finding 001](docs/findings/001-gocbcore-cannot-observe-syncwrites.md). Packaged for upstream
submission in [contrib/gocbcore-syncwrites](contrib/gocbcore-syncwrites/) — a clean diff against
v10.9.3, verified to apply and build against a pristine checkout.

**Two buckets.** `hw-r1` has one replica (majority 2 of 3 — the ordinary case). `hw-r2` has two
replicas, where majority is *still* 2, so a durable write is acknowledged by a minority of
replicas. That asymmetry is its own invariant.

## Roadmap

- [x] **Phase 0** — environment, cluster provisioning, DCP tap, SyncWrite decoding, `doctor`
- [x] **Phase 1** — workload driver; three-outcome recording (ok / fail / **indeterminate**), because
      an ambiguous write treated as failed produces phantom violations
- [x] **Phase 2** — stream resumption: persisted vBucket UUIDs, snapshot boundaries, rollback
      handling — verified against a real failover ([finding 002](docs/findings/002-failover-branches-most-vbuckets.md))
- [x] **Phase 3** — nemesis: freeze (cgroup), kill, stop, partition — seeded and always recovered
- [x] **Phase 4a** — condition-triggered faults; `audit` re-reads the cluster and decides whether
      every acknowledged write survived
- [x] **Phase 4b** — Porcupine linearizability over the register model, confirming the loss
      independently of the audit
- [ ] **Phase 5** — remaining invariants (pending-read semantics, `SYNC_WRITE_IN_PROGRESS`,
      HCS ≤ HPS, the five rollback cases individually)

## Related work

[**TESSERA**](https://github.com/santoshcheethiralame-dot/TESSERA) — a distributed, sharded,
replicated key-value store on a from-scratch LSM engine, in dependency-free Rust, with deterministic
simulation testing that caught a real split-brain.

The two are deliberately complementary. TESSERA is a closed world: every seam was designed to be
injectable, which is exactly what makes seed-reproducible DST possible there. Highwater is the
opposite problem — a production system whose seams you do not control, where the only way to see
inside is the protocol it already speaks. Storage-engine and simulation-kernel engineering lives in
TESSERA; this repository does not duplicate it.

## References

- [Durability](https://docs.couchbase.com/server/current/learn/data/durability.html) — levels, SyncWrite states, the four ambiguous cases
- [Automatic failover](https://docs.couchbase.com/server/current/learn/clusters-and-availability/automatic-failover.html) — thresholds and the refuse-to-fail-over conditions
- [DCP protocol flow](https://github.com/couchbase/kv_engine/blob/master/docs/dcp/documentation/protocol-flow.md) and [rollback](https://github.com/couchbase/kv_engine/blob/master/docs/dcp/documentation/rollback.md)
- [Magma: a high data density storage engine used in Couchbase](https://www.vldb.org/pvldb/vol15/p3496-lakshman.pdf) — PVLDB Vol 15
- [Porcupine](https://github.com/anishathalye/porcupine) — the linearizability checker

## License

MIT
