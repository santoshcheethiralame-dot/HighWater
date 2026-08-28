# 001 — gocbcore cannot observe SyncWrites over DCP

**Category:** SDK capability gap (upstream)
**Affects:** `github.com/couchbase/gocbcore/v10` v10.9.3, Couchbase Server 8.0.2
**Status:** confirmed by wire-level measurement; local patch in progress

## Claim

A `gocbcore` DCP consumer cannot observe Couchbase's SyncWrite durability protocol
as it runs. The prepare→commit transitions are carried by DCP messages the library
does not define, and the snapshot-marker fields that *do* carry durability state
are only populated on disk snapshots.

## Evidence

Instrumented `dcpcomponent.go` to log every snapshot marker's wire shape and its
decoded fields, then ran 64 durable writes at `majority` against a 3-node cluster
with a Magma bucket (128 vBuckets, 1 replica) while tapping all vBuckets:

```
192 markers  extras=20             → V1  (no durability fields exist in V1)
128 markers  extras=1  value=52    → V2.2

[hw] vb 127 extras 1 val 52 start 0 end 45 mvs 0 hcs 0 hps 0
[hw] vb 124 extras 1 val 52 start 0 end 32 mvs 0 hcs 0 hps 0
```

The 52-byte V2.2 payload matches the documented layout exactly —
8 (start) + 8 (end) + 4 (flags) + 8 (MVS) + 8 (HCS) + 8 (purge) + 8 (HPS) — so the
offsets are right and the zeros are real values, not misreads.

Every V2 marker has `start=0`: they are **backfill** markers. Every marker produced
by the live durable writes is **V1**.

## Mechanism

Three separate things are required to see durability state, and gocbcore provides
one of them.

**1. `max_marker_version` is rejected unless collections are enabled.**
The server returns `NOT_SUPPORTED` (status 131) on the control otherwise. This is
undocumented; it is a guard in `DcpProducer::control()` whose comment explains it
exists "to avoid having to deal with purge-seqno from `markLegacyDiskSnapshot`".
gocbcore leaves `IoConfig.UseCollections` false for DCP agents, so a caller must
set it explicitly. *Workaround exists.*

**2. `enable_sync_writes` is never sent.**
`DcpProducer::control()` uses it to set `supportsSyncReplication` and can upgrade
`maxMarkerVersion` to V2_0. gocbcore has no code path that sends it — the string
does not appear anywhere in the module. *Requires a patch.*

**3. `DCP_PREPARE`, `DCP_COMMIT` and `DCP_ABORT` are not implemented.**
The opcodes are not defined in `memd`, and `dcpcomponent.go` handles only
`CmdDcpSnapshotMarker`, `CmdDcpMutation`, `CmdDcpDeletion`, `CmdDcpExpiration`,
`CmdDcpEvent`, `CmdDcpStreamEnd`, `CmdDcpOsoSnapshot` and `CmdDcpSeqNoAdvanced`.
Anything else is dropped silently. *This is the blocking gap.*

Point 3 is why (1) and (2) are not sufficient. The snapshot marker communicates
HCS and MVS so that a consumer **resuming from a disk snapshot** knows where
prepares end. For an in-memory snapshot the durability state is conveyed by the
prepare and commit messages themselves — which is exactly what the measurement
shows: V2 markers only on backfill, V1 on live traffic.

Observed side effect: with `enable_sync_writes` negotiated, durable writes stop
appearing as mutations entirely (0 live mutations against 128 backfill ones),
because they now arrive as prepare/commit and are discarded.

## Consequence

Enabling sync writes on a stock gocbcore consumer makes durable writes *invisible*
rather than visible. A tool that needs to watch the durability protocol has to
extend the library.

## Wire format (for the patch)

`DCP_PREPARE`, opcode **0x60**, 31 bytes of extras:

| Offset | Size | Field |
|---|---|---|
| 0 | 8 | by_seqno |
| 8 | 8 | rev_seqno |
| 16 | 4 | flags |
| 20 | 4 | expiration |
| 24 | 4 | lock_time |
| 28 | 1 | NRU |
| 29 | 1 | deleted |
| 30 | 1 | durability level |

Key follows extras; value optional; datatype in the header. The consumer must not
reply. Commit and abort opcodes still to be confirmed from the source.

## Status

A local `replace` directive points at a patched gocbcore that adds
`DCPConfig.UseSyncWrites` and sends the control. That part is verified working —
the control is accepted and V2.2 markers are negotiated. Decoding prepare, commit
and abort is the remaining work, and is what this finding blocks on.

If it holds up, it is worth proposing upstream via Gerrit: the change is additive,
opt-in, and the wire formats are already documented in `kv_engine`.

## Caveats

- Confirmed against one server version (8.0.2-5503-enterprise) and one SDK version.
- The V1/V2 split on live vs backfill snapshots is inferred from the measurement
  plus `DcpProducer::control()`; the marker-version selection code in
  `active_stream.cc` has not yet been read directly, so the *reason* is
  well-supported but not proven from source.
- `cbstats dcp` was not successfully used to confirm the negotiated flags
  server-side. Doing so would make this airtight.
