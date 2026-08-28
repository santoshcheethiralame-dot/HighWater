package observer

import (
	"testing"
	"time"

	"github.com/couchbase/gocbcore/v10"
)

// Every test here pins a bug that actually occurred, or a property whose failure
// would be silent. A recorder that quietly loses state does not crash — it
// produces confident, wrong reports.

func newTestRecorder() *Recorder {
	r := NewRecorder()
	now := time.Unix(0, 0)
	r.clock = func() time.Time {
		now = now.Add(time.Millisecond)
		return now
	}
	return r
}

// TestV1MarkerDoesNotClobberDurabilityCounters is the regression test for the
// bug that made the harness look broken for hours.
//
// A stream interleaves V1 and V2 snapshot markers. V1 carries no durability
// fields, so they decode as zero. Assigning unconditionally let every V1 marker
// erase what a V2 marker had just delivered, and the counters appeared never to
// advance — which was misread as the server not sending them at all.
func TestV1MarkerDoesNotClobberDurabilityCounters(t *testing.T) {
	r := newTestRecorder()

	// A V2 marker delivers the counters.
	r.SnapshotMarker(gocbcore.DcpSnapshotMarker{
		VbID:               7,
		StartSeqNo:         0,
		EndSeqNo:           100,
		HighPreparedSeqNo:  90,
		HighCompletedSeqNo: 85,
		MaxVisibleSeqNo:    80,
	})
	// A V1 marker follows, carrying nothing.
	r.SnapshotMarker(gocbcore.DcpSnapshotMarker{VbID: 7, StartSeqNo: 100, EndSeqNo: 120})

	st := r.Stats()
	if st.MaxHPS != 90 || st.MaxHCS != 85 || st.MaxMVS != 80 {
		t.Fatalf("counters after a V1 marker = HPS %d, HCS %d, MVS %d; want 90, 85, 80 — "+
			"a V1 marker must not erase what a V2 marker delivered",
			st.MaxHPS, st.MaxHCS, st.MaxMVS)
	}
}

func TestCountersAreHighWaterMarks(t *testing.T) {
	r := newTestRecorder()
	r.SnapshotMarker(gocbcore.DcpSnapshotMarker{VbID: 1, HighCompletedSeqNo: 50})
	r.SnapshotMarker(gocbcore.DcpSnapshotMarker{VbID: 1, HighCompletedSeqNo: 20})

	if got := r.Stats().MaxHCS; got != 50 {
		t.Errorf("MaxHCS = %d, want 50 — counters are monotonic within a branch", got)
	}
}

func TestPrepareCommitAccounting(t *testing.T) {
	r := newTestRecorder()
	r.Prepare(gocbcore.DcpPrepare{VbID: 3, SeqNo: 10, Key: []byte("k1")})
	r.Prepare(gocbcore.DcpPrepare{VbID: 3, SeqNo: 11, Key: []byte("k2")})
	r.Commit(gocbcore.DcpCommit{VbID: 3, PreparedSeqNo: 10, CommitSeqNo: 12})

	st := r.Stats()
	if st.Prepares != 2 || st.Commits != 1 || st.StillPending != 1 {
		t.Fatalf("prepares %d, commits %d, pending %d; want 2, 1, 1",
			st.Prepares, st.Commits, st.StillPending)
	}
	// Every prepare must be accounted for. A shortfall means the tap lost
	// messages, which invalidates any conclusion drawn from it.
	if st.Commits+st.Aborts+st.StillPending != st.Prepares {
		t.Error("prepares do not balance against commits + aborts + pending")
	}
}

func TestAbortIsRecordedAsResolution(t *testing.T) {
	r := newTestRecorder()
	r.Prepare(gocbcore.DcpPrepare{VbID: 3, SeqNo: 10, Key: []byte("k1")})
	r.Abort(gocbcore.DcpAbort{VbID: 3, PreparedSeqNo: 10, AbortSeqNo: 11})

	res := r.Resolutions()
	if len(res) != 1 {
		t.Fatalf("resolutions = %d, want 1", len(res))
	}
	if !res[0].Aborted {
		t.Error("resolution should be marked aborted")
	}
	if res[0].Key != "k1" {
		t.Errorf("key = %q, want k1", res[0].Key)
	}
	if r.Stats().StillPending != 0 {
		t.Error("an aborted prepare is resolved, not pending")
	}
}

// TestOrphanResolutionIsCountedNotDropped: a commit for a prepare we never saw
// is legitimate — a stream opened mid-flight, or resumed after a rollback, sees
// resolutions for prepares it missed. Silently dropping them would hide a tap
// that is losing messages, so they are counted separately.
func TestOrphanResolutionIsCountedNotDropped(t *testing.T) {
	r := newTestRecorder()
	r.Commit(gocbcore.DcpCommit{VbID: 3, PreparedSeqNo: 999, CommitSeqNo: 1000})

	st := r.Stats()
	if st.OrphanResolutions != 1 {
		t.Errorf("orphan resolutions = %d, want 1", st.OrphanResolutions)
	}
	if len(r.Resolutions()) != 0 {
		t.Error("an orphan has no prepare to resolve, so it produces no resolution")
	}
}

// TestPrepareValueIsExtracted underpins the exact abort-to-client correlation.
// Joining on key alone is only suggestive; the unique value is what names the
// single operation responsible.
func TestPrepareValueIsExtracted(t *testing.T) {
	r := newTestRecorder()
	r.Prepare(gocbcore.DcpPrepare{
		VbID: 1, SeqNo: 5, Key: []byte("k"),
		Value: []byte(`{"value":4242,"pad":"xxx"}`),
	})
	r.Abort(gocbcore.DcpAbort{VbID: 1, PreparedSeqNo: 5})

	res := r.Resolutions()
	if len(res) != 1 || !res[0].HasValue || res[0].Value != 4242 {
		t.Fatalf("resolution value = %+v, want value 4242 present", res[0])
	}
}

func TestPrepareWithoutParseableValue(t *testing.T) {
	r := newTestRecorder()
	// A delete's prepare carries no body; anything not written by this harness
	// will not match the shape. Both are expected, not errors.
	r.Prepare(gocbcore.DcpPrepare{VbID: 1, SeqNo: 5, Key: []byte("k")})
	r.Commit(gocbcore.DcpCommit{VbID: 1, PreparedSeqNo: 5, CommitSeqNo: 6})

	res := r.Resolutions()
	if len(res) != 1 || res[0].HasValue {
		t.Fatalf("resolution = %+v, want HasValue false", res[0])
	}
}

// TestRollbackDiscardsStateAboveThePoint pins the other half of the rollback
// fix. A rollback moves the stream to a different history branch, where the
// durability counters can legitimately be lower and where prepares above the
// rollback point never happened. Keeping either would report a timeline that no
// longer exists.
func TestRollbackDiscardsStateAboveThePoint(t *testing.T) {
	r := newTestRecorder()
	r.SnapshotMarker(gocbcore.DcpSnapshotMarker{
		VbID: 4, HighPreparedSeqNo: 90, HighCompletedSeqNo: 85, MaxVisibleSeqNo: 80,
	})
	r.Prepare(gocbcore.DcpPrepare{VbID: 4, SeqNo: 40, Key: []byte("below")})
	r.Prepare(gocbcore.DcpPrepare{VbID: 4, SeqNo: 60, Key: []byte("above")})

	r.ResetForRollback(4, 50)

	st := r.Stats()
	if st.MaxHPS != 0 || st.MaxHCS != 0 || st.MaxMVS != 0 {
		t.Errorf("counters after rollback = HPS %d, HCS %d, MVS %d; want all zero",
			st.MaxHPS, st.MaxHCS, st.MaxMVS)
	}
	if st.StillPending != 1 {
		t.Errorf("pending after rollback = %d, want 1 — "+
			"only the prepare above the rollback point should be discarded", st.StillPending)
	}
	if r.RolledBackPrepares() != 1 {
		t.Errorf("rolled-back prepares = %d, want 1", r.RolledBackPrepares())
	}
	if st.Rollbacks != 1 {
		t.Errorf("rollbacks = %d, want 1", st.Rollbacks)
	}
}

func TestResumePointsCaptureSnapshotBoundaries(t *testing.T) {
	r := newTestRecorder()
	r.SetVBUUID(2, 0xdeadbeef)
	r.SnapshotMarker(gocbcore.DcpSnapshotMarker{VbID: 2, StartSeqNo: 100, EndSeqNo: 200})
	r.Mutation(gocbcore.DcpMutation{VbID: 2, SeqNo: 150})

	points := r.ResumePoints()
	var found bool
	for _, p := range points {
		if p.VBucket != 2 {
			continue
		}
		found = true
		// All four fields matter: the UUID identifies the history branch, and
		// the snapshot boundaries are what let the server judge whether the
		// position is coherent. A bare sequence number is not enough.
		if p.VBUUID != 0xdeadbeef || p.SeqNo != 150 || p.SnapStart != 100 || p.SnapEnd != 200 {
			t.Errorf("resume point = %+v; want uuid deadbeef, seqno 150, snap 100-200", p)
		}
	}
	if !found {
		t.Fatal("no resume point recorded for vbucket 2")
	}
}

func TestConcurrentRecordingIsSafe(t *testing.T) {
	r := newTestRecorder()
	done := make(chan struct{})
	for w := 0; w < 4; w++ {
		go func(base uint64) {
			for i := uint64(0); i < 200; i++ {
				seq := base*1000 + i
				r.Prepare(gocbcore.DcpPrepare{VbID: 1, SeqNo: seq})
				r.Commit(gocbcore.DcpCommit{VbID: 1, PreparedSeqNo: seq, CommitSeqNo: seq + 1})
				r.Stats()
			}
			done <- struct{}{}
		}(uint64(w))
	}
	for w := 0; w < 4; w++ {
		<-done
	}
	st := r.Stats()
	if st.Prepares != 800 || st.Commits != 800 || st.StillPending != 0 {
		t.Fatalf("prepares %d, commits %d, pending %d; want 800, 800, 0",
			st.Prepares, st.Commits, st.StillPending)
	}
}
