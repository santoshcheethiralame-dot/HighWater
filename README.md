# highwater

**Couchbase acknowledged 56 durable writes. Then it lost them.**

Both of those things are supposed to be possible. `majority` durability promises
that a majority of nodes hold your write *in memory* — it says nothing about
disk. Kill that majority before the flush completes and the write is gone, and
the documentation says so plainly.

Nobody had shown it. Couchbase is one of the very few major distributed databases
with **no published Jepsen analysis** — MongoDB has five; Cassandra, etcd, Redis,
Scylla, TiDB, CockroachDB and YugabyteDB all have one.

This is that experiment, and the tooling that made it possible.

```
LOST   hw::89   acknowledged 5144 at 09:40:48.414, cluster now holds 4515
LOST   hw::98   acknowledged 4949 at 09:40:48.099, cluster now holds 4480

56 acknowledged write(s) lost  (50 regressed, 6 absent)
  at durability level "majority"

NOT LINEARIZABLE — no valid total order exists for this history
```

| Durability level | Peak disk queue | Killed at | Writes lost | Linearizable? |
|---|---|---|---|---|
| `majority` | 533 | 533 items | **56** | **No** |
| `persistToMajority` | 24 | 24 items | **0** | Yes |

Two independent methods agree on both arms: a direct value comparison, and
[Porcupine](https://github.com/anishathalye/porcupine) — a general
linearizability checker that knows nothing about durability levels.

---

## Contents

- [The idea](#the-idea)
- [Quickstart](#quickstart)
- [Architecture](#architecture)
- [Usage](#usage)
- [How the experiment works](#how-the-experiment-works)
- [Findings](#findings)
- [Design decisions](#design-decisions)
- [The gocbcore patch](#the-gocbcore-patch)
- [Testing](#testing)
- [Related work](#related-work)
- [References](#references)

---

## The idea

Most chaos testing treats the database as a black box: hit it, see what breaks,
infer the rest from client responses. That misses the interesting half, because a
client cannot distinguish **"the write was never prepared"** from **"the write was
prepared and then aborted."**

Couchbase doesn't require you to guess. A durable write reaches a DCP consumer as
a **prepare**, followed by either a **commit** or an **abort**:

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as Active node
    participant R as Replica
    participant T as highwater tap

    C->>A: upsert key, durability=majority
    A->>A: write prepare at seqno 41
    A-->>T: DCP_PREPARE seqno=41 level=majority
    A->>R: replicate prepare

    rect rgb(255, 235, 235)
    Note over C,R: PENDING — readers still see the old value.<br/>All four documented ambiguous outcomes live here.
    end

    R-->>A: ack
    A-->>C: success
    A-->>T: DCP_COMMIT prepared=41 commit=42
    Note over T: now durable and visible
```

Between those two messages the write is *pending*: it holds a sequence number,
but readers are still served the previous value. **That interval is exactly where
all four documented ambiguous outcomes live.** A client that times out, or whose
node dies, inside that window genuinely cannot know whether its write survived.

An observer watching the stream can.

Highwater tracks every prepare from arrival to resolution, correlates it against
what the client was told, and injects faults underneath. That is the difference
between running a chaos test against a database and **instrumenting its
replication protocol**.

> Getting this far required extending `gocbcore`, which cannot observe SyncWrites
> at all — see [the patch](#the-gocbcore-patch).

---

## Quickstart

Requires Docker and Go 1.27+. On Windows, WSL2 with systemd.

```bash
./scripts/setup-wsl.sh     # Go, Docker Engine, tooling      (once)
./cluster.sh up            # 3-node cluster, 2 buckets       (~2 min first run)
make doctor                # verify the tap can see the protocol
```

`doctor` is the acceptance test, and the last line is the one that matters:

```
✓ go toolchain                   go1.27.0 linux/amd64
✓ every node reachable           3/3 nodes answered
✓ cluster healthy                3 nodes, 8.0.2-5503-enterprise
✓ buckets configured             hw-r1(r=1,maj=2) hw-r2(r=2,maj=2) 128 vBuckets
✓ durable write (majority)       acked in 6ms
✓ DCP tap + SyncWrite counters   64 prepares -> 64 commits (0 aborts),
                                 slowest 6ms, 0 pending, 0 orphans

all checks passed — the environment can observe the durability protocol.
```

Then reproduce the headline result:

```bash
./scripts/durability-window.sh majority 9500
THRESHOLD=15 ./scripts/durability-window.sh persistToMajority 9600
```

---

## Architecture

```mermaid
flowchart TB
    subgraph hw["highwater"]
        direction LR
        W["workload<br/>unique value per write"]
        N["nemesis<br/>freeze · kill · stop · partition"]
        O["observer<br/>DCP tap, one stream per vBucket"]
    end

    CB[("Couchbase<br/>3 nodes · Magma · 128 vBuckets")]

    W -->|durable writes| CB
    N -->|faults, on a condition| CB
    CB -->|prepare / commit / abort| O

    W --> H[("history<br/>what clients believed")]
    O --> P[("protocol record<br/>what the protocol did")]

    H --> CK["check"]
    P --> CK
    H --> AU["audit"]
    H --> VE["verify"]
    AU -.->|"-record appends<br/>the read-back"| H
```

Two records of the same interval. **The history says what clients believed; the
protocol record says what the durability protocol actually did.** Neither alone
can distinguish an abort behind an ambiguous response, which is correct, from an
abort behind an acknowledged success, which is not.

### Package layout

| Package | Responsibility |
|---|---|
| `internal/observer` | DCP tap. Streams, resumption, rollback, prepare/commit/abort accounting |
| `internal/workload` | Concurrent clients; every write carries a globally unique value |
| `internal/history` | Three-outcome recording, JSONL, the outcome classifier |
| `internal/nemesis` | Faults, and the triggers that decide *when* they fire |
| `internal/checker` | Porcupine register model, partitioned by key |
| `internal/cluster` | Management REST — node health, bucket topology |
| `cmd/highwater` | `doctor`, `run`, `check`, `audit`, `verify` |

---

## Usage

### `doctor` — verify the environment

Resolves every node, checks cluster health and bucket topology, performs a
durable write, then taps DCP and asserts that prepares actually resolve.

```bash
./bin/highwater doctor
```

It taps **before** writing, deliberately. Streaming from seqno 0 serves a disk
backfill of history whose SyncWrites settled long ago; the tap has to be open
first for what follows to be live protocol traffic.

### `run` — drive a workload while watching the protocol

```bash
./bin/highwater run -seed 42 -duration 30s -workers 8 -keys 16 \
    -durability majority -faults kill -queue-min 300
```

| Flag | Meaning |
|---|---|
| `-seed N` | Reproducible schedule. A finding without its seed is an anecdote |
| `-workers N` | Concurrent clients |
| `-keys N` | Distinct keys. Fewer means more contention |
| `-valuesize N` | Pad documents, to make the flusher fall behind |
| `-durability` | `none`, `majority`, `majorityAndPersistActive`, `persistToMajority` |
| `-faults` | `freeze`, `kill`, `stop`, `partition` |
| `-queue-min N` | Fire faults when the disk queue reaches N items, **instead of on a timer** |
| `-hold`, `-every` | Fault duration and, for the timer trigger, spacing |
| `-checkpoint PATH` | Resume the tap from a saved position, and save the new one |

```
  6641 ops: 6633 ok, 0 fail, 8 indeterminate

  protocol view:
    prepares            4325
    commits             4325
    aborts              0
    still pending       0
    orphan resolutions  0
```

### `check` — correlate aborts against what clients were told

```bash
./bin/highwater check -seed 4004
```

Decides the first invariant: **an acknowledged durable write must never be
aborted.** The join is on the unique value, so an aborted prepare names the single
client operation that issued it.

```
aborted prepares: 45
  matched to a client write: 39  (39 indeterminate, 0 failed, 0 acknowledged)
  every aborted prepare was reported to its client as indeterminate or failed
```

It reports the prepare accounting **first** and refuses to trust its own
conclusions if `commits + aborts + pending ≠ prepares` — a shortfall means the tap
lost messages, not that the server misbehaved.

### `audit` — did every acknowledged write survive?

```bash
./bin/highwater audit -seed 9500 -record
```

Re-reads the cluster and compares each key against the last write its client was
told had succeeded. `-record` appends the read-back into the history, which is
what lets `verify` see past the fault.

### `verify` — linearizability

```bash
./bin/highwater verify -seed 9500 -viz out.html
```

Three outcomes, and they are not two:

| Result | Meaning |
|---|---|
| `linearizable` | Every operation fits a total order consistent with real time |
| `NOT LINEARIZABLE` | No such order exists — a genuine violation |
| `unknown` | The checker hit its time limit. **This is not a pass** |

---

## How the experiment works

The headline result took three attempts. The first two failed in instructive
ways.

```mermaid
flowchart TD
    A["<b>Attempt 1</b> — kill on a timer"]
    A -->|"disk queue was 0:<br/>nothing was in flight"| B["0 lost — proved nothing"]
    B -->|"pad docs to 8KB,<br/>fire on queue depth not time"| C["<b>Attempt 2</b> — queue reaches 533"]
    C --> D["56 acknowledged writes lost"]
    D -->|"but the workload stopped, so<br/>nothing ever read the stale values"| E["verify says linearizable"]
    E -->|"append the read-back<br/>with audit -record"| F["<b>NOT LINEARIZABLE</b><br/>confirmed independently"]

    style B fill:#5a3535,color:#ffffff
    style D fill:#3f5535,color:#ffffff
    style F fill:#2d5a2d,color:#ffffff
```

### Why the trigger matters

A timer fires whenever it happens to fire — which, for a durability test, is
almost always an uninteresting moment. The entire difference between `majority`
and `persistToMajority` lives in the window between a write being acknowledged
in memory and reaching disk.

```mermaid
flowchart TB
    subgraph timer["Timer trigger — fires whenever it happens to"]
        direction LR
        T1["queue: 0 items"] --> T2["kill"] --> T3["nothing was in flight"] --> T4["0 lost — vacuous"]
    end

    subgraph cond["Condition trigger — fires only when it can reveal something"]
        direction LR
        C1["poll ep_queue_size"] --> C2{"at threshold?"}
        C2 -->|"no"| C1
        C2 -->|"yes: 533 queued"| C3["kill"] --> C4["56 lost — meaningful"]
    end

    timer --> cond

    style T4 fill:#5a3535,color:#ffffff
    style C4 fill:#3f5535,color:#ffffff
```

### The control arm demonstrates the mechanism

Under an identical workload, `persistToMajority` **never got its disk queue above
32**, against 533 for `majority`. The level blocks until a majority holds the
mutation on disk, so the dangerous state cannot form. **The safety property is
directly observable as the absence of the window.**

That also meant the first control run never fired at all (threshold 300, peak 32)
and proved nothing. It was re-run at threshold 15 so the kill genuinely landed,
at depth 23, losing nothing.

> "The fault fired and found nothing" and "the fault never fired" look identical
> in output unless the tool says which. `Trigger` reports an unmet condition
> rather than exiting quietly.

---

## Findings

| # | Finding |
|---|---|
| [000](docs/findings/000-wsl-docker-subnet-collision.md) | Docker bridge silently unroutable under WSL2 — a subnet collision that makes a healthy cluster look broken |
| [001](docs/findings/001-gocbcore-cannot-observe-syncwrites.md) | **gocbcore cannot observe SyncWrites.** Negotiating them makes durable writes *disappear* rather than become visible |
| [002](docs/findings/002-failover-branches-most-vbuckets.md) | One node failover rolls back **78 of 128** vBucket streams |
| [003](docs/findings/003-durability-levels-indistinguishable-at-this-scale.md) | A **negative result**: why the first comparison could not discriminate, and what it needed |
| [004](docs/findings/004-majority-loses-acknowledged-writes.md) | **`majority` loses acknowledged writes** when the majority dies before the flush |

Finding 003 is the one worth reading. It found nothing, and the honest write-up
of *why* is what produced 004.

---

## Design decisions

### Three outcomes, not two

An operation is `ok`, `fail`, or **`info`** — indeterminate. The classification
rule is deliberately asymmetric:

```mermaid
flowchart TD
    E["SDK error"] --> Q{"positively known<br/>to have failed?"}
    Q -->|"yes: unambiguous timeout,<br/>durability impossible,<br/>CAS mismatch"| F["fail<br/>did not take effect"]
    Q -->|"no: ambiguous timeout,<br/>durability ambiguous,<br/>request canceled"| I["info<br/>may or may not<br/>have taken effect"]
    Q -->|"unrecognised error"| I

    F --> FC["excluded from the<br/>linearizability check"]
    I --> IC["included, with an<br/>infinite return time"]

    style F fill:#5a3535,color:#ffffff
    style I fill:#5a5035,color:#ffffff
```

**Anything not positively known to have failed is indeterminate, including
unrecognised errors.** Calling an ambiguous result a failure lets the checker
assert a write did not happen — and if it did, the checker reports a violation
that never occurred. One direction invents bugs; the other only misses them.
Inventing bugs is far worse in a tool whose entire output is a claim about
someone else's correctness.

Indeterminate operations enter Porcupine with `Return = MaxInt64`, so their
linearization point may fall anywhere from the call to the end of history — which
covers both "it took effect" and, by placing it after every read, "it was never
observed."

### Magma at 128 vBuckets

Couchstore is fixed at 1024 vBuckets on Linux. Magma can use 128 or 1024, and at
128 it needs only **100 MiB per node** — the 1 GiB minimum applies only at 1024.
So this gives **8× fewer DCP streams and lower memory**, which is what makes the
whole thing run on a laptop.

### Faults through Docker's own API

`pause` uses the **cgroup freezer**; `network disconnect` gives a real partition
without the container needing `NET_ADMIN`. Both work against the stock Couchbase
image with nothing installed.

| Fault | Mechanism | Why it earns its place |
|---|---|---|
| `freeze` | cgroup freezer | The node keeps its TCP connections and cluster membership but answers nothing — Couchbase's documented *"disk unresponsive but not returning errors"* auto-failover trigger. A killed node can never show you this |
| `kill` | SIGKILL | No chance to flush. Tests whether an acknowledged write was *really* durable |
| `stop` | graceful shutdown | The contrast with `kill` is the point: anything surviving `stop` but not `kill` was only durable in memory |
| `partition` | network disconnect | The node keeps running and still believes it is in the cluster. Both sides make progress — the split-brain condition |

Faults are seeded and **always** recovered, including when a run is cancelled
mid-fault: recovery runs on a context detached from the parent, because a harness
that leaves a cluster wedged is worse than one that finds nothing.

### Stream resumption needs three things, not one

```mermaid
flowchart TD
    R["Reconnect a DCP stream"] --> A["sequence number reached"]
    R --> B["vBucket UUID<br/>the history branch"]
    R --> C["snapshot boundaries<br/>start and end"]

    A --> S{"server compares against<br/>its failover table"}
    B --> S
    C --> S

    S -->|"UUID absent from the table"| R0["rollback to 0<br/>histories diverged"]
    S -->|"items already purged"| R0
    S -->|"consumer is ahead"| RP["partial rollback"]
    S -->|"snapshot straddles<br/>a branch point"| RS["rollback to snapStart"]
    S -->|"histories match"| OK["no rollback"]

    style R0 fill:#5a3535,color:#ffffff
    style OK fill:#2d5a2d,color:#ffffff
```

A consumer storing **only a sequence number** resumes from that number on the new
branch *with no error at all* — reading a different history and never knowing.
The UUID is what makes divergence detectable. The snapshot boundaries are what
make the resume point a state that actually existed: the protocol docs are
explicit that a consumer "must not publish a partial snapshot," because there was
no point in time at which only part of it was true.

This is the same triple Couchbase's own XDCR checkpoints persist.

### A probed subnet, not a fixed one

WSL2 puts its own `eth0` on a `172.x` range that varies per machine, and a Docker
network overlapping it is **silently unroutable** — the longer host prefix wins
and container traffic leaves via `eth0`. `cluster.sh` probes for a subnet with no
conflicting on-link route and records the result in `.highwater.env`. See
[finding 000](docs/findings/000-wsl-docker-subnet-collision.md).

### Two properties of DCP that shape everything

**DCP deduplicates.** Create A, create B, modify A, and a consumer receives
seqnos 2 and 3 — **seqno 1 is never sent.** DCP is a state-convergence mechanism,
not a change log. Any design assuming it observes every mutation is wrong.

**Snapshot boundaries are the consistency unit.** Checkpointing mid-snapshot and
resuming there reconstructs a view of the data that never existed.

---

## The gocbcore patch

The stock Go SDK core **cannot observe SyncWrites**, and the failure mode is
nasty: negotiating them makes durable writes *disappear* from a consumer rather
than become visible, with no error. Measured against Server 8.0.2 — 64 durable
writes at `majority`, **0 mutations observed**.

Four additive changes, packaged in
[`contrib/gocbcore-syncwrites/`](contrib/gocbcore-syncwrites/):

| Change | Why |
|---|---|
| Opcodes `0x60`–`0x63` in `memd` | prepare, seqno-acknowledged, commit and abort were undefined |
| Those three added to `cidSupportedOps` | Otherwise keys keep their ULEB128 collection-ID prefix and `CollectionID` is always 0 — a **silent** corruption yielding plausible-looking keys |
| `DCPConfig.UseSyncWrites` | Sends the `enable_sync_writes` control the library never sent |
| `StreamObserverSyncWrites` | A separate **optional** interface, dispatched by type assertion |

Opt-in twice over: nothing changes unless a caller sets `UseSyncWrites`, and a
`StreamObserver` that does not implement the new interface ignores these messages
exactly as before. **No existing implementation needs updating.**

Ships with 11 tests, and verified to apply, build and pass against a **pristine
v10.9.3 checkout** — not just the working copy it was developed in.

---

## Testing

```bash
make check          # fmt + vet + test -race
go test -race ./...
```

898 lines across six test files. Coverage where a bug would matter:

| Package | Coverage |
|---|---|
| `config` | 77.3% |
| `checker` | 76.3% |
| `observer` | 54.5% |
| `history` | 53.0% |
| `nemesis` | 30.8% |

**Most of these pin bugs that actually happened.** A bug in this logic is not a
bug in a tool — it is a false claim about someone else's database.

- `TestV1MarkerDoesNotClobberDurabilityCounters` — V1 markers erasing counters a
  V2 marker had just delivered, misread for hours as the server not sending them
- `TestUnknownInitialStateAllowsPriorValues` — the checker reported a clean,
  fault-free run as **NOT LINEARIZABLE** because the bucket outlives a run.
  Publishing that would have been a false accusation
- `TestRollbackDiscardsStateAboveThePoint` — state surviving onto a history
  branch where it never happened
- `TestPartitionRecoveryRequiresAnAddress` — a fault that would be irreversible
  without restoring the original IP
- `TestDiskQueueReportsAnUnmetCondition` — "fired and found nothing" versus
  "never fired"

`cluster`, `doctor` and `workload` are thin wrappers over a live cluster and are
exercised by `doctor` itself rather than by unit tests.

---

## Related work

[**TESSERA**](https://github.com/santoshcheethiralame-dot/TESSERA) — a distributed,
sharded, replicated key-value store on a from-scratch LSM engine, in
dependency-free Rust, with deterministic simulation testing that caught a real
split-brain.

The two are deliberately complementary. TESSERA is a **closed world**: every seam
was designed to be injectable, which is exactly what makes seed-reproducible DST
possible there. Highwater is the opposite problem — a production system whose
seams you do not control, where the only way to see inside is the protocol it
already speaks. Storage-engine and simulation-kernel engineering lives in TESSERA;
this repository does not duplicate it.

---

## Status

- [x] Environment, cluster provisioning, DCP tap, SyncWrite decoding, `doctor`
- [x] Workload driver with three-outcome recording
- [x] Stream resumption: vBucket UUIDs, snapshot boundaries, rollback handling
- [x] Nemesis: freeze, kill, stop, partition — seeded, always recovered
- [x] Condition-triggered faults; `audit` decides durability invariants
- [x] Porcupine linearizability, confirming the loss independently
- [ ] Remaining invariants: pending-read semantics, `SYNC_WRITE_IN_PROGRESS`,
      `HCS <= HPS`, the five rollback cases individually

### Honest limits

- One run per arm for finding 004. **56 is a sample, not a rate.**
- The two arms necessarily fired at different queue depths — a deep queue cannot
  be produced at `persistToMajority`, which is the point, not a flaw.
- Nodes are restarted, not replaced. This tests loss of in-memory state, not loss
  of a node's storage.
- Killed nodes are chosen by name, not by which ones actually acknowledged. With
  2 replicas on 3 nodes the killed pair is very likely to include the
  acknowledgers — but "very likely" is not "by construction."
- Verified against **one** server version, 8.0.2-5503-enterprise.

---

## References

- [Durability](https://docs.couchbase.com/server/current/learn/data/durability.html) — levels, SyncWrite states, the four ambiguous cases
- [Automatic failover](https://docs.couchbase.com/server/current/learn/clusters-and-availability/automatic-failover.html) — thresholds, and when it refuses to run
- [DCP protocol flow](https://github.com/couchbase/kv_engine/blob/master/docs/dcp/documentation/protocol-flow.md) · [concepts](https://github.com/couchbase/kv_engine/blob/master/docs/dcp/documentation/concepts.md) · [rollback](https://github.com/couchbase/kv_engine/blob/master/docs/dcp/documentation/rollback.md)
- [Magma: a high data density storage engine used in Couchbase](https://www.vldb.org/pvldb/vol15/p3496-lakshman.pdf) — PVLDB Vol 15
- [Porcupine](https://github.com/anishathalye/porcupine) — the linearizability checker
- [Jepsen analyses](https://jepsen.io/analyses) — the list Couchbase is absent from

## License

MIT
