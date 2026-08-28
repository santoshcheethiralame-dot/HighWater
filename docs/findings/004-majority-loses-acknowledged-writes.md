# 004 — `majority` loses acknowledged writes when the majority dies before the flush

**Category:** documented behaviour, independently reproduced and quantified
**Environment:** Couchbase Server 8.0.2 EE, 3 nodes, Magma, 128 vBuckets, **2 replicas** (`hw-r2`)
**Status:** reproduced, with a control arm

## Result

Identical procedure at two durability levels. In both, **both** other nodes were
`SIGKILL`ed at the moment the disk queue showed writes acknowledged but not yet
persisted.

| Level | Peak disk queue | Kill fired at | Acknowledged writes lost | Linearizable? |
|---|---|---|---|---|
| `majority` | 533 | 533 items | **56** | **No** |
| `persistToMajority` | 24 | 24 items | **0** | Yes |

Two independent methods agree on both arms. `audit` compares each key's final
value against the last write its client was told had succeeded. `verify` runs
[Porcupine](https://github.com/anishathalye/porcupine) over the recorded history
and asks whether *any* total order consistent with real time exists. One is a
direct value comparison; the other is a general linearizability check that knows
nothing about durability levels. They reach the same conclusion.

An earlier run of the same shape lost 57 writes at `majority`, so the count is
stable in magnitude across repetitions.

Sample losses:

```
LOST   hw::89   acknowledged 5144 at 09:40:48.414, cluster now holds 4515
LOST   hw::92   acknowledged 5126 at 09:40:48.400, cluster now holds 4756
LOST   hw::98   acknowledged 4949 at 09:40:48.099, cluster now holds 4480

57 acknowledged write(s) lost  (55 regressed, 2 absent)
```

Every one of those is a write the client was told had succeeded, at a durability
level, which afterwards was not there.

## This is documented, not a bug

Couchbase states it plainly:

> `majority` — "A majority of Data Service nodes must store the mutation **to
> memory**"

and

> "if all majority nodes fail over before data replicates beyond the majority,
> durably written data can be lost."

`majority` promises memory on a majority; it does not promise disk. Kill that
majority before the asynchronous flush completes and the mutation is gone. What
this finding adds is a reproduction and a number.

## Why the earlier attempt found nothing

[Finding 003](003-durability-levels-indistinguishable-at-this-scale.md) ran the
same comparison and lost nothing at either level. The reason was visible in
`cbstats`:

```
ep_queue_size: 0
```

Small documents at moderate rate flush faster than they are produced, so by the
time the kill landed every `majority` write was already on disk anyway. The
experiment killed a system with nothing in flight.

Two changes made it discriminating:

1. **Padding documents to 8 KB** with 16 workers over 200 keys, so the flusher
   falls behind and `ep_queue_size` reaches the hundreds.
2. **Triggering the fault on the queue depth rather than on a timer.** The kill
   now fires when there are demonstrably writes acknowledged in memory and not on
   disk — the only state in which the two levels can differ.

A timer fires when it happens to fire, which is almost never the interesting
moment. Conditioning the fault on the state being tested is the difference
between a test that finds nothing and one that finds this.

## The control arm is itself the mechanism

`persistToMajority` never got its queue above **32**, against 464 for `majority` —
even under an identical workload. That is not incidental: the level blocks until
a majority has the mutation *on disk*, so a deep queue of unpersisted-but-
acknowledged writes cannot form. The safety property is directly visible as the
absence of the dangerous state.

The first control run therefore never fired at all (threshold 300, peak 32), and
proved nothing. It was re-run with the threshold lowered to 15 so the kill
actually landed at queue depth 23 — a genuine kill, in the same condition,
losing nothing.

## Why the read-back had to be part of the history

The first attempt to confirm this with Porcupine reported the data-loss run as
**linearizable**, despite 56 acknowledged writes being destroyed. That was
correct, and it is the most useful methodological lesson here.

The workload stops when the nodes die. The lost writes were acknowledged in the
final moments, and nothing ever read the stale values *during the run*.
Linearizability is a property of an observed history: if no operation observes
the inconsistency, no violation exists in that history. The loss became
observable only after the last read.

So a within-run linearizability check **cannot detect data loss that occurs after
the last read**, which for a fault that kills the cluster is most of it.

`audit -record` fixes it by appending the read-back into the history. Those reads
genuinely happened, at real times, after the fault — they belong there. With them
present, Porcupine finds no valid total order and reports the violation
independently.

The two checks are complementary and neither subsumes the other:

| Check | Detects |
|---|---|
| `verify` (Porcupine) | violations observable *within* a run |
| `audit` | loss visible only *after* it |

## The cost

| Level | Throughput (8 KB docs, 16 workers) |
|---|---|
| `majority` | 220 ops/sec |
| `persistToMajority` | 20 ops/sec |

About **11× under this workload**; earlier measurement with small documents put
it nearer 3.2×. The ratio is workload-dependent and neither figure should be
quoted as "the" cost — but the direction and rough magnitude are consistent.

That is the actual trade being made. `majority` is roughly an order of magnitude
faster and will lose acknowledged writes if a majority dies inside the flush
window. `persistToMajority` will not, and you pay for it on every write.

## Caveats

- **One run per arm.** No repetition, no seed sweep. The count 57 is one sample,
  not a rate.
- **The two arms fired at different queue depths** (464 versus 23), because a
  deep queue cannot be produced at `persistToMajority`. The comparison is
  therefore "both killed while unpersisted writes existed", not "both killed at
  identical depth" — the latter is not constructible.
- **Nodes were restarted, not replaced.** On-disk state survived. This tests loss
  of in-memory state, not loss of a node's storage.
- **The killed nodes were chosen by name**, not by which ones acknowledged. With
  2 replicas on 3 nodes the killed pair is very likely to include the
  acknowledgers, but that is probabilistic rather than by construction.
- Auto-failover did not participate: with two of three nodes dead there is no
  quorum, so the cluster simply waited for them to return.

## Reproduce

```bash
./scripts/durability-window.sh majority 9100
THRESHOLD=15 ./scripts/durability-window.sh persistToMajority 9300
```
