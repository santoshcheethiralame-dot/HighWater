# 003 — the durability levels are indistinguishable at this scale, and why

**Category:** methodology — a negative result about the test, not about Couchbase
**Environment:** Couchbase Server 8.0.2 EE, 3 nodes, Magma, 128 vBuckets, **2 replicas** (`hw-r2`)
**Status:** reproduced at both levels; the experiment does not discriminate

## What was tested

Invariants I1, I2, I3 and I10 all turn on the same question: does an acknowledged
durable write survive losing the nodes that acknowledged it?

`hw-r2` has two replicas across three nodes, so every node holds a copy of every
vBucket. Majority is **2** — the same as at one replica — so a durable write is
acknowledged once the active and one replica hold it, leaving one replica
possibly behind. That asymmetry is invariant I10.

The procedure, identical at both levels:

1. 25s workload, 8 workers, 12 keys, recording every acknowledged write.
2. `SIGKILL` **both** other nodes simultaneously — the majority.
3. Restart them, wait for the cluster to return.
4. Re-read every key and compare against the last acknowledged write.

## Result

| Level | Throughput | Acknowledged writes lost |
|---|---|---|
| `majority` | 603 ops/sec | **0** |
| `persistToMajority` | 190 ops/sec | **0** |

Every acknowledged write survived at both levels.

## Why this does not prove what it looks like it proves

`majority` guarantees only that a majority holds the mutation **in memory**.
`persistToMajority` guarantees a majority has it **on disk**. The whole
difference lives in the window between a write being acknowledged in memory and
being flushed to disk. A `SIGKILL` inside that window should lose a `majority`
write and not a `persistToMajority` one.

That window was never open:

```console
$ cbstats 127.0.0.1:11210 -b hw-r2 all | grep -E 'ep_queue_size|ep_diskqueue_items'
 ep_diskqueue_items:  0
 ep_queue_size:       0
```

The disk write queue is **empty**. At 603 ops/sec spread over 12 keys, Couchbase
flushes faster than the workload produces, so by the time the kill lands a
`majority` write is already persisted anyway. The experiment kills a system with
nothing in flight, and unsurprisingly loses nothing.

Restarting the same containers compounds it: the on-disk state survives, so
anything that reached disk comes back regardless of what was promised.

## What the result actually says

Two things, both worth stating plainly:

1. **No durability violation was found**, which is a real if weak observation:
   under simultaneous loss of the majority, with the disk queue empty, both
   levels held.
2. **`persistToMajority` costs 3.2× throughput and bought nothing measurable
   here.** That is not an argument against it — it is an argument that this test
   cannot see what it is for. The guarantee matters exactly when the disk queue
   is deep, which is when the system is under pressure, which is precisely the
   condition this test failed to create.

Reporting the first without the second would be the misleading version.

## What a discriminating test needs

At least one of:

- **A deep disk queue.** Far higher write throughput, larger values, or many more
  keys — enough that `ep_queue_size` is consistently non-zero at the moment of
  the kill. `ep_queue_size` should be the trigger for the fault, not a wall clock.
- **A slow disk.** Throttling container I/O (`--device-write-bps`) widens the
  memory-to-disk window without needing volume.
- **Destroyed rather than restarted nodes.** `docker rm` plus a fresh container
  removes the on-disk copy, so only what was replicated elsewhere survives.
- **A kill targeted at the acknowledging nodes.** Currently the two killed nodes
  are chosen by name, not by which ones actually acknowledged. With 2 replicas
  and 3 nodes the killed pair is very likely to include the acknowledgers, but
  "very likely" is not the same as "by construction".

The first of these is the most useful, because `ep_queue_size` gives a direct
signal for when the interesting window is open. Triggering the nemesis on that
condition rather than on a timer would turn this from a test that happens to
catch nothing into one that only fires when there is something to catch.

## Caveats

- Single run per level. No repetition, no seed sweep.
- Container restart preserves disk; this is not a test of node replacement.
- The throughput figures come from these two runs on a laptop and are useful only
  as a ratio, not as absolute numbers.
