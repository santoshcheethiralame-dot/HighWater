# highwater

Watching Couchbase's durability protocol from the inside, while breaking it from the outside.

> **Status: Phase 0 — environment and DCP tap.** The harness can stand up a 3-node cluster, issue
> durable writes, and stream the SyncWrite protocol's internal counters live. Fault injection and
> invariant checking are next. See [Roadmap](#roadmap).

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

Couchbase does not require you to guess. A DCP snapshot marker carries three fields:

| Field | Meaning |
|---|---|
| `HighPreparedSeqNo` | how far durable-write **prepares** have been acknowledged |
| `HighCompletedSeqNo` | how far durable writes have been **committed or aborted** |
| `MaxVisibleSeqNo` | what a non-DCP client is allowed to **see** |

Those are the SyncWrite state machine's own counters, streamed live, per vBucket. Highwater taps
them with `gocbcore`'s DCP agent and correlates that internal timeline against what clients
observed, while faults are injected underneath.

That is the difference between running a chaos test against a database and instrumenting its
replication protocol.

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
./cluster.sh hosts         # prints the /etc/hosts lines to add
make doctor                # verify end to end
```

`doctor` is the acceptance test. It resolves the node names, checks cluster health, validates the
bucket topology, performs a durable write, then opens DCP streams on all 128 vBuckets and asserts
that `HighCompletedSeqNo` actually advances. If that last check passes, the harness can see the
durability protocol.

## Design notes

**Magma at 128 vBuckets.** Couchstore is fixed at 1024 vBuckets on Linux; Magma can use 128 or
1024, and 128 is the default for new Enterprise 8.0 buckets. Magma at 128 needs only **100 MiB per
node** — the 1 GiB minimum applies only at 1024. So this choice gives 8× fewer DCP streams *and*
lower memory, which is what makes the whole thing run on a laptop.

**Static container IPs.** Couchbase's cluster map hands clients the nodes' own hostnames, and a DCP
client connects to every node directly rather than through one endpoint. Fixed IPs plus
`/etc/hosts` makes that resolvable and stable across restarts.

**Two buckets.** `hw-r1` has one replica (majority 2 of 3 — the ordinary case). `hw-r2` has two
replicas, where majority is *still* 2, so a durable write is acknowledged by a minority of
replicas. That asymmetry is its own invariant.

## Roadmap

- [x] **Phase 0** — environment, cluster provisioning, DCP tap, `doctor`
- [ ] **Phase 1** — workload driver; three-outcome recording (ok / fail / **indeterminate**), because
      an ambiguous write treated as failed produces phantom violations
- [ ] **Phase 2** — full stream resumption: persisted failover logs and all five rollback cases
- [ ] **Phase 3** — nemesis: `SIGSTOP`/`SIGCONT` freeze, `SIGKILL`, `iptables` REJECT vs DROP,
      rebalance under load — seeded and replayable
- [ ] **Phase 4** — invariant checking, Porcupine linearizability, findings, report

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
