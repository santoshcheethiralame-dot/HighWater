package observer

import (
	"context"
	"errors"
	"fmt"

	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

// OpenStreamsFrom opens a stream per vBucket, resuming from a checkpoint where
// one exists and handling rollback when the server rejects our position.
//
// The server decides a rollback is needed by comparing the vBucket UUID and
// snapshot boundaries we present against its own failover table. There are five
// outcomes, documented in kv_engine's rollback.md:
//
//   - our UUID is absent from its table (histories diverged)  -> roll back to 0
//   - the items we need were already purged                   -> roll back to 0
//   - we hold data beyond its history (we were ahead)         -> partial rollback
//   - our snapshot straddles a branch point                   -> partial to SnapStart
//   - histories match and we are merely behind                -> no rollback
//
// The first four all arrive as the same error carrying a target sequence number,
// so they are handled uniformly: reset local state to that point and retry. The
// distinction between them matters for interpreting *why* it happened, which is
// why the resulting rollbacks are recorded rather than silently absorbed.
//
// A rollback to 0 after a failover is the observable signature of a replica
// being promoted with less data than the consumer had already seen — that is,
// of acknowledged-but-unreplicated writes disappearing.
func (t *Tap) OpenStreamsFrom(ctx context.Context, numVBuckets int,
	resume map[uint16]ResumePoint) error {

	const endOfTime = gocbcore.SeqNo(0xFFFFFFFFFFFFFFFF)
	const maxRollbacks = 3

	for vb := 0; vb < numVBuckets; vb++ {
		vbID := uint16(vb)

		// Start from the checkpoint if we have one. A zero UUID means "no history
		// preference", which the server always accepts and never rolls back.
		var (
			vbUUID    gocbcore.VbUUID
			startSeq  gocbcore.SeqNo
			snapStart gocbcore.SeqNo
			snapEnd   gocbcore.SeqNo
		)
		if p, ok := resume[vbID]; ok {
			vbUUID = gocbcore.VbUUID(p.VBUUID)
			startSeq = gocbcore.SeqNo(p.SeqNo)
			snapStart = gocbcore.SeqNo(p.SnapStart)
			snapEnd = gocbcore.SeqNo(p.SnapEnd)
		}

		for attempt := 0; ; attempt++ {
			err := t.openOne(ctx, vbID, vbUUID, startSeq, endOfTime, snapStart, snapEnd)
			if err == nil {
				break
			}

			// Target the value type, not a pointer: gocbcore constructs this as
			// `err = DCPRollbackError{...}` with a value receiver on Error(), so
			// errors.As against *DCPRollbackError never matches. That mistake is
			// silent — the rollback simply surfaces as an unhandled error — and it
			// only shows up once a rollback is actually provoked.
			var rb gocbcore.DCPRollbackError
			if !errors.As(err, &rb) {
				return fmt.Errorf("vb %d: stream request: %w", vbID, err)
			}
			if attempt >= maxRollbacks {
				// Repeated rollbacks on one vBucket mean our position keeps being
				// rejected. Failing loudly beats looping: a stream that silently
				// restarts forever would look like a working tap that sees nothing.
				return fmt.Errorf("vb %d: rolled back %d times, giving up at seqno %d",
					vbID, attempt, uint64(rb.SeqNo))
			}

			t.Recorder.ResetForRollback(vbID, uint64(rb.SeqNo))

			// Retry from exactly the point the server named. Snapshot boundaries
			// collapse to that seqno: we are no longer inside a snapshot.
			startSeq = rb.SeqNo
			snapStart, snapEnd = rb.SeqNo, rb.SeqNo
			// Drop the UUID so the retry cannot be rejected for the same reason;
			// the server supplies the authoritative failover log on success.
			vbUUID = 0
		}
	}
	return nil
}

// openOne issues a single stream request and waits for its outcome.
func (t *Tap) openOne(ctx context.Context, vbID uint16, vbUUID gocbcore.VbUUID,
	start, end, snapStart, snapEnd gocbcore.SeqNo) error {

	done := make(chan error, 1)

	_, err := t.agent.OpenStream(
		vbID,
		memd.DcpStreamAddFlagActiveOnly,
		vbUUID, start, end, snapStart, snapEnd,
		t.Recorder,
		gocbcore.OpenStreamOptions{},
		func(entries []gocbcore.FailoverEntry, err error) {
			if err == nil && len(entries) > 0 {
				// The producer returns its failover log on success and the consumer
				// is required to persist it. The last entry is the branch we are now
				// on; without it, a later reconnect cannot tell "resuming where I
				// left off" from "the branch I was on no longer exists".
				t.Recorder.SetVBUUID(vbID, uint64(entries[len(entries)-1].VbUUID))
			}
			done <- err
		},
	)
	if err != nil {
		return err
	}

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
