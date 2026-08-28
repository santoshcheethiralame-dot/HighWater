package observer

import (
	"encoding/json"
	"time"

	"github.com/couchbase/gocbcore/v10"
)

// This file implements gocbcore.StreamObserverSyncWrites, which is what lets the
// harness watch the durability protocol rather than infer it.
//
// A durable write reaches a DCP consumer as a prepare followed by either a
// commit or an abort. Between those two messages the write is *pending*: it
// occupies a sequence number, but a reader is still served the previous value.
// That interval is the window in which every one of Couchbase's four documented
// ambiguous outcomes lives — a client that times out, or whose node fails, in
// that window genuinely cannot know whether its write survived.
//
// Tracking the interval directly is the point of the project. Everything the
// invariants need — how long prepares stay pending, whether a commit ever
// arrives, whether an abort follows a client-visible success — comes from here.

// Pending is a prepare that has not yet been committed or aborted.
type Pending struct {
	VBucket uint16
	SeqNo   uint64
	Key     string

	// Value is the payload the prepare carried, when it parses as the harness
	// document shape. Every write uses a globally unique value, so this is what
	// lets an abort be tied to one specific client operation instead of merely
	// to a key that also saw hundreds of other writes.
	Value    int64
	HasValue bool

	Level     gocbcore.DcpDurabilityLevel
	Deleted   bool
	FirstSeen time.Time
}

// Resolution records how a prepare ended.
type Resolution struct {
	Pending
	CommittedAt uint64 // commit seqno, 0 if aborted
	Aborted     bool
	Latency     time.Duration
}

// Prepare records a durable write entering the pending state.
func (r *Recorder) Prepare(p gocbcore.DcpPrepare) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.vb(p.VbID)
	s.Prepares++
	s.LastSeqNo = p.SeqNo

	if r.pending == nil {
		r.pending = make(map[pendingKey]Pending)
	}
	pend := Pending{
		VBucket:   p.VbID,
		SeqNo:     p.SeqNo,
		Key:       string(p.Key),
		Level:     p.DurabilityLevel,
		Deleted:   p.Deleted,
		FirstSeen: r.now(),
	}
	// A prepare for a delete carries no body, and a prepare written by anything
	// other than this harness will not match the shape. Both are expected.
	if len(p.Value) > 0 {
		var d struct {
			Value *int64 `json:"value"`
		}
		if err := json.Unmarshal(p.Value, &d); err == nil && d.Value != nil {
			pend.Value, pend.HasValue = *d.Value, true
		}
	}
	r.pending[pendingKey{p.VbID, p.SeqNo}] = pend
}

// Commit records a prepare becoming durable and visible.
func (r *Recorder) Commit(c gocbcore.DcpCommit) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.vb(c.VbID)
	s.Commits++
	s.LastSeqNo = c.CommitSeqNo

	r.resolve(c.VbID, c.PreparedSeqNo, c.CommitSeqNo, false)
}

// Abort records a prepare that failed to become durable.
//
// An abort after the client already saw success would be a genuine durability
// violation; an abort after an ambiguous response is expected behaviour. The
// checker needs both sides of that comparison, which is why aborts are retained
// rather than merely counted.
func (r *Recorder) Abort(a gocbcore.DcpAbort) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.vb(a.VbID)
	s.Aborts++
	s.LastSeqNo = a.AbortSeqNo

	r.resolve(a.VbID, a.PreparedSeqNo, 0, true)
}

// resolve moves a pending prepare into the resolved list. Callers hold r.mu.
//
// A commit or abort for an unknown prepare is not an error: a stream opened
// mid-flight, or resumed after a rollback, can legitimately see the resolution
// of a prepare it never observed. Those are counted separately rather than
// silently dropped, because a rising count is a signal that the tap is missing
// messages.
func (r *Recorder) resolve(vb uint16, preparedSeqNo, commitSeqNo uint64, aborted bool) {
	k := pendingKey{vb, preparedSeqNo}
	p, ok := r.pending[k]
	if !ok {
		r.orphanResolutions++
		return
	}
	delete(r.pending, k)

	r.resolved = append(r.resolved, Resolution{
		Pending:     p,
		CommittedAt: commitSeqNo,
		Aborted:     aborted,
		Latency:     r.now().Sub(p.FirstSeen),
	})
}

// PendingCount reports prepares still awaiting a commit or abort.
func (r *Recorder) PendingCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending)
}

// Resolutions returns a copy of every prepare that has been resolved.
func (r *Recorder) Resolutions() []Resolution {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Resolution, len(r.resolved))
	copy(out, r.resolved)
	return out
}

// OldestPending returns the longest-outstanding prepare, if any. A prepare that
// stays pending well beyond the 10s SyncWrite timeout is worth investigating.
func (r *Recorder) OldestPending() (Pending, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var oldest Pending
	found := false
	for _, p := range r.pending {
		if !found || p.FirstSeen.Before(oldest.FirstSeen) {
			oldest, found = p, true
		}
	}
	return oldest, found
}
