# gocbcore: DCP SyncWrite support

The patch this repository depends on, packaged for submission upstream.

`0001-dcp-syncwrites.patch` is a clean diff against **gocbcore v10.9.3** — no
harness-specific code, no debug instrumentation. `COMMIT_MSG.txt` is the commit
message in Couchbase's Motivation / Modifications / Result form.

## What it does

A `gocbcore` DCP consumer cannot observe SyncWrites. Once a durable write is in
play the server sends `CMD_DCPPREPARE` (0x60) followed by `CMD_DCPCOMMIT` (0x62)
or `CMD_DCPABORT` (0x63) instead of `CMD_DCPMUTATION`. gocbcore defines none of
those opcodes, and `dcpcomponent` silently drops anything outside its eight
handled cases.

It also never sends the `enable_sync_writes` control that `DcpProducer::control`
uses to set `supportsSyncReplication`.

The combination is worse than a gap: negotiating sync writes makes durable writes
**disappear** from a consumer rather than become visible, with no error. Measured
against Server 8.0.2 — 64 durable writes at `majority`, 0 mutations observed.

Four additive changes:

| Change | File |
|---|---|
| Opcodes 0x60–0x63 plus `Name()` entries | `memd/cmdcode.go` |
| Prepare/commit/abort added to `cidSupportedOps` | `memd/cidsupporttable.go` |
| `DCPConfig.UseSyncWrites` sends the control | `dcpagent_config.go`, `dcpagent.go`, `memdclientdialer_component.go` |
| Decoding plus `StreamObserverSyncWrites` | `dcp_syncwrites.go` (new), `dcpcomponent.go` |

The `cidSupportedOps` entry is the one most easily missed. Without it the packet
layer does not strip the leading ULEB128 collection ID, so keys arrive with a
binary prefix and `CollectionID` is always zero — a silent corruption that yields
plausible-looking keys rather than an error.

Opt-in twice over: nothing changes unless a caller sets `UseSyncWrites`, and a
`StreamObserver` that does not implement the new interface ignores these messages
exactly as before. No existing implementation needs updating.

## Tests

Eleven, in the project's existing stdlib style, no new dependencies.

`dcp_syncwrites_test.go` covers the decoders: field-by-field decoding of a
well-formed prepare, commit and abort; the `deleted` flag; stream IDs; the
durability-level constants against the server's encoding; and the short-packet
guards for **every** truncated length from 0 up to the required size, since a
malformed frame from the network must be rejected rather than panicking inside an
IO goroutine. It also pins that longer-than-expected extras are accepted, so a
future server adding trailing fields does not break existing consumers.

`memd/cmdcode_syncwrites_test.go` pins the four opcode values against
`kv_engine`'s `opcode.h` and their `Name()` strings, and asserts that prepare,
commit and abort are collection-encoded while `seqno_acknowledged` is not. A
wrong opcode would not fail loudly — the consumer would simply never match the
command and drop the message, which is the exact failure this change removes.

To make the decoders testable they were extracted from the switch in
`dcpcomponent.go` into three pure functions taking a `*memd.Packet`. The switch
cases are now thin.

## Verified

Couchbase Server 8.0.2 Enterprise, 3 nodes, Magma, 128 vBuckets:

```
64 prepares -> 64 commits (0 aborts), 0 pending, 0 orphans
```

Under repeated node kills the accounting still balances — 4934 prepares
resolving to 4888 commits and 45 aborts, 1 pending — and every abort correlates
exactly with the operation its client was told was ambiguous.

The patch has also been applied to a pristine `v10.9.3` checkout, built, and had
its tests run there, independently of the working copy it was developed in.

## Submitting

Couchbase does **not** accept GitHub pull requests for this repository. Review
happens on Gerrit at `review.couchbase.org`.

**One-time setup**

1. Register at https://review.couchbase.org
2. Settings → Agreements → sign the **CLA**. Without it every push is rejected
   with `Upload denied for project`.
3. Register the email address the commits are authored with.
4. Add an SSH public key. Gerrit's SSH port is **29418**.
5. File a ticket in the **GOCBC** project at https://issues.couchbase.com and put
   its number in the commit subject, replacing `GOCBC-XXXX`.

**Per-change**

```bash
git clone https://github.com/couchbase/gocbcore.git
cd gocbcore
git checkout v10.9.3

git remote add gerrit ssh://<user>@review.couchbase.org:29418/gocbcore
scp -P 29418 <user>@review.couchbase.org:hooks/commit-msg .git/hooks/
chmod +x .git/hooks/commit-msg

git apply ../contrib/gocbcore-syncwrites/0001-dcp-syncwrites.patch
git add -A
git commit -F ../contrib/gocbcore-syncwrites/COMMIT_MSG.txt

git push gerrit HEAD:refs/for/master
```

The `commit-msg` hook generates the `Change-Id` trailer. **This is the step
people miss.** Without it a re-push creates a second review instead of a new
patch set on the existing one; the placeholder `Change-Id` in `COMMIT_MSG.txt`
should be deleted and left to the hook.

**Review**

Three labels, not two:

| Label | Range | Who |
|---|---|---|
| `Verified` | −1…+1 | the Build Bot, automatically |
| `Code-Review` | −2…+2 | humans; **+2 required to submit** |
| `Well-Formed` | — | automated commit-message hygiene |

Add the SDK reviewers as reviewers on the change. Address feedback by amending
and re-pushing with the same `Change-Id`, which creates patch set 2, 3, and so on.

## Before pushing

- Rebase onto current `master` rather than `v10.9.3` — this patch was developed
  against the released tag, and `dcpcomponent.go` may have moved.
- Re-verify against the server version claimed in the commit message.
- Consider whether the maintainers would prefer the decoders to stay inline in
  the switch. Extracting them was done for testability and is easy to revert if
  they disagree; the tests are the part worth defending.

Running the root-package tests requires network access to fetch `testify`, which
this patch does not add — it is already a test dependency of the repository.
