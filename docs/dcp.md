# DCP, and what it lets you see

Notes on Couchbase's Database Change Protocol as it matters to this harness. Everything here is
sourced from Couchbase's own documentation and the `kv_engine` protocol docs; links at the bottom.

## What DCP is

DCP is the stream Couchbase uses internally for everything that needs to follow changes: intra-cluster
replication, index maintenance, XDCR, backup, and Sync Gateway. It is a binary protocol over the KV
port (11210), and clients speak it the same way the server's own components do.

That last point is what makes this project possible. There is no privileged internal channel — the
replication protocol is available to any authenticated client, and it carries more state than the
KV API does.

## Stream lifecycle

```
Open Connection (named)
   └─ Control  (flow control, dead-connection detection)   [optional]
      └─ Stream Request, per vBucket
         └─ OK + Failover Log        ← the consumer must persist this
            └─ Snapshot Marker (start, end, HPS, HCS, MVS, purge)
               └─ Mutation | Deletion | Expiration ...
                  └─ Snapshot Marker ...
                     └─ Stream End (with a reason)
```

**The connection name is not decoration.** If a second connection opens with the same name, the
server closes the first one. Concurrent taps must use distinct names, or they will silently evict
each other.

**A stream is per vBucket.** There is no cluster-wide stream. To observe a whole bucket you open
one stream per vBucket, and each connects to whichever node currently hosts that vBucket's active
copy — which is why every node's hostname must resolve from the client.

## The durability counters

This is the reason Highwater exists. Every snapshot marker carries:

| Field | Meaning |
|---|---|
| `HighPreparedSeqNo` (HPS) | how far durable-write **prepares** have been acknowledged |
| `HighCompletedSeqNo` (HCS) | how far durable writes have been **committed or aborted** |
| `MaxVisibleSeqNo` (MVS) | the highest seqno a **non-DCP client** may observe |
| `PurgeSeqNo` | below this, tombstones have been purged |

A SyncWrite moves through *pending* → *committed* or *aborted*. While pending, "if you read a value
that's undergoing a durable write, Couchbase Server returns the value that existed before" — which
is exactly what `MaxVisibleSeqNo` encodes: prepares exist in the seqno space but are not visible.

So the gap between HPS and HCS is the set of writes that are prepared but not yet resolved. Watching
that gap open and close while a node is killed is watching the durability protocol run.

A useful sanity invariant: **HCS ≤ HPS**, always. Something cannot be completed before it is prepared.

## Deduplication — the trap

From `kv_engine/docs/dcp/documentation/concepts.md`: snapshots "deduplicate multiple versions of
the key by keeping only the latest value of the key."

Create A, create B, then modify A:

```
Seqno   [1]   2    3
Key      A    B    A        [N] = deduplicated, never transmitted
```

The consumer receives `SnapshotMarker{start: 2, end: 3}`, then `2:B`, then `3:A`. **Seqno 1 is
never sent.**

Consequences:

- DCP is a **state-convergence mechanism, not a change log.** A consumer never sees every mutation,
  only the surviving value per key per snapshot.
- Anything built on DCP that needs full history — audit, CDC with intermediate states — is built on
  a false premise.
- For this harness: the observer counts what it received, and that count is a lower bound on what
  happened. It can never be used to assert "only N writes occurred."

## Snapshot boundaries are the consistency unit

Also from the protocol docs: a consumer "must not publish a partial snapshot," because in the
example above "there never existed a point in time when document B existed and A did not."

A snapshot is the smallest unit that corresponds to a real past state of the vBucket. This is why
resumption state is a *triple* — `(startSeqNo, snapStartSeqNo, snapEndSeqNo)` — not just a sequence
number. Checkpointing mid-snapshot and resuming there reconstructs a view of the data that never
existed.

Couchbase's own XDCR checkpoint record stores `upr_failover_uuid`, `upr_snapshot_seqno` and
`upr_snapshot_end_seqno` for precisely this reason.

## Failover logs and history branches

A **vBucket UUID** is "a randomly generated 64-bit value which is used to denote a history branch."
The server generates a new one whenever the vBucket's history diverges — most obviously on failover,
when a replica with less data is promoted to active.

The **failover log** is the list of `(vbUUID, seqno)` pairs describing those branch points. The
producer sends it when a stream opens, and **the consumer must persist it.** On reconnect the
consumer presents its last known vbUUID and seqno; the producer compares them against its own
failover table to decide whether the consumer's history is still valid.

This is the mechanism that makes data loss *detectable*. A consumer that ignores the failover log
cannot tell "I am resuming where I left off" from "the branch I was on no longer exists."

## The five rollback cases

When the producer decides the consumer's history has diverged, it responds with a rollback rather
than data. There are exactly five outcomes:

| Case | Result |
|---|---|
| Consumer's vbUUID absent from the producer's failover table | **Rollback to 0** |
| Items the consumer needs were already purged | **Rollback to 0** (unless the consumer opts out) |
| Consumer holds data beyond the producer's history | Partial rollback to the upper boundary |
| Consumer's snapshot straddles a history branch point | Partial rollback to `snapStartSeqNo` |
| History matches, consumer is merely behind | No rollback |

On rollback the consumer must **replace its failover log with the producer's** and re-request from
the rollback point.

Handling all five correctly is Phase 2 work. Phase 0 opens streams with `vbUUID = 0`, which tells
the server "no history preference" and cannot be rolled back — enough to prove the tap works, not
enough to survive a failover.

## Flow control

Without a declared buffer size the producer does not throttle, and a slow consumer simply falls
behind rather than applying backpressure. Highwater sets an 8 MiB buffer. In a fault-injection
harness this matters more than usual: an unbounded producer during a fault window will happily
outrun the observer and make the resulting timeline meaningless.

## Cross-checking with cbstats

DCP is not the only view. These are worth comparing against, and disagreement between them is
itself a finding:

```bash
cbstats <host>:11210 durability-monitor   # in-flight and stuck SyncWrites
cbstats <host>:11210 failovers            # failover log / vBucket UUID history
cbstats <host>:11210 vbucket-seqno        # per-vBucket seqno state
cbstats <host>:11210 dcp                  # per-connection stream state and backlog
```

Note the port: **11210**, the KV port, not the 8091 management port.

## Sources

- [DCP protocol flow](https://github.com/couchbase/kv_engine/blob/master/docs/dcp/documentation/protocol-flow.md)
- [DCP concepts](https://github.com/couchbase/kv_engine/blob/master/docs/dcp/documentation/concepts.md)
- [DCP rollback](https://github.com/couchbase/kv_engine/blob/master/docs/dcp/documentation/rollback.md)
- [Durability](https://docs.couchbase.com/server/current/learn/data/durability.html)
- [`gocbcore` DCP agent](https://github.com/couchbase/gocbcore)
