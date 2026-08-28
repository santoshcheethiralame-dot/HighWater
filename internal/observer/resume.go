package observer

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
)

// Stream resumption, and why it is not simply "remember the last sequence
// number".
//
// A DCP consumer that reconnects must present three things: the sequence number
// it reached, the vBucket UUID identifying the history branch it was following,
// and the boundaries of the snapshot it was inside. The UUID is what makes
// divergence detectable — it is a random 64-bit value the server regenerates
// whenever history branches, most obviously when a replica with less data is
// promoted after a failover.
//
// The snapshot boundaries matter for a subtler reason. A snapshot is the
// smallest unit corresponding to a real past state of the vBucket: the protocol
// docs are explicit that a consumer "must not publish a partial snapshot,"
// because there was no point in time at which only part of it existed. Resuming
// from a bare sequence number in the middle of a snapshot asks the server to
// continue from a state that never occurred. Carrying SnapStart and SnapEnd is
// what lets the producer decide whether that position is coherent, and roll the
// consumer back if it is not.
//
// This is the same triple Couchbase's own XDCR checkpoints persist —
// upr_failover_uuid, upr_snapshot_seqno and upr_snapshot_end_seqno — for exactly
// this reason.

// ResumePoint is everything needed to restart one vBucket's stream.
type ResumePoint struct {
	VBucket   uint16 `json:"vb"`
	VBUUID    uint64 `json:"vbuuid"`
	SeqNo     uint64 `json:"seqno"`
	SnapStart uint64 `json:"snap_start"`
	SnapEnd   uint64 `json:"snap_end"`
}

// Checkpoint is a persisted set of resume points.
type Checkpoint struct {
	Bucket string        `json:"bucket"`
	Points []ResumePoint `json:"points"`
}

// ResumePoints returns the current position of every vBucket being observed.
func (r *Recorder) ResumePoints() []ResumePoint {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]ResumePoint, 0, len(r.state))
	for id, s := range r.state {
		out = append(out, ResumePoint{
			VBucket:   id,
			VBUUID:    s.VBUUID,
			SeqNo:     s.LastSeqNo,
			SnapStart: s.SnapStart,
			SnapEnd:   s.SnapEnd,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].VBucket < out[j].VBucket })
	return out
}

// ResetForRollback discards local state for a vBucket after the server has told
// us our history diverged.
//
// The durability counters are high-water marks within a history branch, but a
// rollback moves us to a different branch where they can legitimately be lower.
// Keeping the old maxima would silently carry a claim about a timeline that no
// longer exists, so they are cleared rather than kept.
func (r *Recorder) ResetForRollback(vbID uint16, toSeqNo uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.vb(vbID)
	s.Rollbacks++
	s.LastSeqNo = toSeqNo
	s.SnapStart, s.SnapEnd = toSeqNo, toSeqNo
	s.HighPreparedSeqNo, s.HighCompletedSeqNo = 0, 0
	s.MaxVisibleSeqNo, s.PurgeSeqNo = 0, 0

	// Prepares above the rollback point never happened on the branch we are now
	// on. Leaving them pending would report phantom stuck writes for the rest of
	// the run.
	for k := range r.pending {
		if k.vb == vbID && k.seqNo > toSeqNo {
			delete(r.pending, k)
			r.rolledBackPrepares++
		}
	}
}

// RolledBackPrepares counts prepares discarded because a rollback moved the
// stream onto a different history branch. A non-zero value is not an error: it
// is the observable consequence of a failover, and exactly what the harness
// exists to make visible.
func (r *Recorder) RolledBackPrepares() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rolledBackPrepares
}

// SaveCheckpoint writes the current resume points.
func SaveCheckpoint(path, bucket string, points []ResumePoint) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := enc.Encode(Checkpoint{Bucket: bucket, Points: points}); err != nil {
		return err
	}
	return f.Sync()
}

// LoadCheckpoint reads resume points, returning nil if the file is absent so a
// first run starts from the beginning without special-casing at the call site.
func LoadCheckpoint(path, bucket string) (map[uint16]ResumePoint, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var cp Checkpoint
	if err := json.NewDecoder(f).Decode(&cp); err != nil {
		return nil, err
	}
	if cp.Bucket != bucket {
		return nil, fmt.Errorf("checkpoint is for bucket %q, not %q", cp.Bucket, bucket)
	}

	out := make(map[uint16]ResumePoint, len(cp.Points))
	for _, p := range cp.Points {
		out[p.VBucket] = p
	}
	return out, nil
}
