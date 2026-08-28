# 002 — one node failover rolls back 61% of vBucket streams

**Category:** observed behaviour, not a defect
**Environment:** Couchbase Server 8.0.2 EE, 3 nodes, Magma, 128 vBuckets, 1 replica
**Status:** reproduced

## What was observed

A DCP consumer holding a checkpoint from before a single-node auto-failover was
rolled back on **78 of 128 vBuckets** when it resumed.

```
resuming from /tmp/hw.checkpoint (128 vBuckets)
78 vBuckets rolled back on resume (0 prepares discarded)
```

## How it was produced

1. Auto-failover timeout lowered from its 120s default to the 5s minimum.
2. A 20s workload at `majority` durability, with the tap saving a checkpoint of
   every vBucket's `(vbUUID, seqno, snapStart, snapEnd)`.
3. `hw2` killed with SIGKILL. Auto-failover fired after roughly 9 seconds and the
   node moved to `inactiveFailed`, promoting its replicas.
4. The tap restarted from the now-stale checkpoint.

## Why 78

With 3 nodes, 128 vBuckets and 1 replica, roughly a third of the active vBuckets
lived on the failed node. Their replicas were promoted, and a promoted replica
starts a **new history branch** — the server generates a fresh 64-bit vBucket
UUID for it. The consumer's stored UUID no longer appears in the failover table,
so the server rejects its position and names a sequence number to restart from.

78 is larger than the ~43 vBuckets whose *active* copy was on the killed node,
which is the part worth noting: branching is not confined to the vBuckets that
were directly hosted there. Rebalancing during recovery moves ownership more
broadly, and each move that discards un-replicated state creates a branch.

## What it demonstrates

**Rollback is the observable signature of a failover**, and any consumer that
does not handle it will either stall or silently resume on a timeline that no
longer exists. Both failure modes are quiet.

The rollback response is also how a consumer *detects* that acknowledged writes
may have been discarded. A consumer that stored only a sequence number, with no
vBucket UUID, would have resumed from that number on the new branch without any
error — reading a different history and never knowing.

## Bug this found in the harness

The rollback path had been written but never executed, and it was wrong:

```go
var rb *gocbcore.DCPRollbackError   // never matches
if !errors.As(err, &rb) { ... }
```

`gocbcore` constructs the error as a **value** (`err = DCPRollbackError{...}`)
with a value receiver on `Error()`, so `errors.As` against the pointer type never
matches. The rollback surfaced as an unhandled error instead:

```
error: open streams: vb 46: stream request: rollback is required |
  {"status_code":35,"error_name":"ROLLBACK", ...} | {"seq_no":25}
```

Nothing about that is loud until a rollback actually happens, which is why the
nemesis was built before the rollback machinery rather than after it. Writing the
handler first would have produced exactly this bug with nothing to catch it.

## Secondary observation

While `hw2` was failed over, the cluster ran on two nodes and durable writes
returned `durability_impossible` — 8,742 of them in a 15s run. That is the server
declining unambiguously rather than accepting a write it cannot make durable, and
the classifier records it as a definite failure rather than as indeterminate.

An unambiguous refusal is the *good* outcome here. Silently accepting those writes
is what would have been alarming.

## Caveats

- Single reproduction, one topology. The 78 figure will move with replica count,
  vBucket count and how much the recovery rebalance shifts ownership.
- `0 prepares discarded` only because the checkpoint came from a quiescent run
  with nothing in flight. A checkpoint taken mid-load would discard prepares
  above the rollback point, and that path is still unexercised.
- Auto-failover was run at its 5s minimum to make this reachable in a short test.
  Production defaults are 120s.
