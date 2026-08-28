// Package observer taps Couchbase's Database Change Protocol (DCP) to watch the
// SyncWrite durability protocol from the inside.
//
// The reason this package exists: a DCP snapshot marker carries
// HighPreparedSeqNo, HighCompletedSeqNo and MaxVisibleSeqNo — the durability
// state machine's own counters. HPS is how far durable-write *prepares* have
// been acknowledged; HCS is how far they have been committed or aborted;
// MaxVisibleSeqNo is what a non-DCP client is allowed to see. Streaming those
// live, per vBucket, while faults are injected is what separates instrumenting
// the replication protocol from black-box chaos testing.
//
// Two properties of DCP that shape everything here:
//
//  1. DCP deduplicates. Create A, create B, modify A yields seqnos 2 and 3 —
//     seqno 1 is never sent. DCP is a state-convergence mechanism, not a change
//     log, so nothing may assume it observes every mutation.
//  2. Snapshot boundaries are the consistency unit. A consumer must never
//     publish a partial snapshot, because there was no point in time at which
//     only part of it existed.
package observer

import (
	"sync"
	"time"

	"github.com/couchbase/gocbcore/v10"
)

// VBState is the most recent protocol state seen for one vBucket.
type VBState struct {
	VBucket uint16

	// From the latest snapshot marker.
	SnapStart          uint64
	SnapEnd            uint64
	HighPreparedSeqNo  uint64
	HighCompletedSeqNo uint64
	MaxVisibleSeqNo    uint64
	PurgeSeqNo         uint64

	// Stream bookkeeping. VBUUID identifies the history branch: it is a random
	// 64-bit value the server regenerates whenever history diverges, which is
	// what makes rollback detectable.
	VBUUID    uint64
	LastSeqNo uint64

	SnapshotType gocbcore.SnapshotState

	Mutations int
	Deletions int
	Prepares  int
	Commits   int
	Aborts    int
	Snapshots int
	V1Markers int
	V2Markers int
	Rollbacks int
	Ended     bool
	EndErr    error
}

// Stats is an aggregate snapshot across every vBucket being observed.
//
// MaxMVS is diagnostic as much as informational: MaxVisibleSeqNo is present in
// every V2 snapshot marker, so a run where MaxMVS stays zero while mutations
// flow means the producer is still sending V1 markers and no durability
// counters exist to read, rather than the counters existing and not advancing.
type Stats struct {
	VBuckets  int
	Streams   int
	Mutations int
	Deletions int
	MaxMVS    uint64
	Snapshots int
	Rollbacks int
	MaxHPS    uint64
	MaxHCS    uint64
	V1Markers int
	V2Markers int

	Prepares          int
	Commits           int
	Aborts            int
	StillPending      int
	OrphanResolutions int
}

// Recorder implements gocbcore.StreamObserver and accumulates per-vBucket state.
// Every method may be called concurrently from gocbcore's IO goroutines.
type Recorder struct {
	mu    sync.Mutex
	state map[uint16]*VBState

	pending            map[pendingKey]Pending
	resolved           []Resolution
	orphanResolutions  int
	rolledBackPrepares int

	// clock is a seam for tests. Latency measured here is consumer-side: the
	// interval between this process observing a prepare and observing its
	// resolution, which includes DCP transit and is therefore an upper bound on
	// the server-side pending window, not a measurement of it.
	clock func() time.Time
}

type pendingKey struct {
	vb    uint16
	seqNo uint64
}

func (r *Recorder) now() time.Time {
	if r.clock != nil {
		return r.clock()
	}
	return time.Now()
}

func NewRecorder() *Recorder {
	return &Recorder{
		state:   make(map[uint16]*VBState),
		pending: make(map[pendingKey]Pending),
	}
}

func (r *Recorder) vb(id uint16) *VBState {
	s, ok := r.state[id]
	if !ok {
		s = &VBState{VBucket: id}
		r.state[id] = s
	}
	return s
}

// Snapshot returns a copy of the current per-vBucket state.
func (r *Recorder) Snapshot() map[uint16]VBState {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[uint16]VBState, len(r.state))
	for id, s := range r.state {
		out[id] = *s
	}
	return out
}

// Stats aggregates across vBuckets.
func (r *Recorder) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	var st Stats
	st.VBuckets = len(r.state)
	for _, s := range r.state {
		st.Mutations += s.Mutations
		st.Deletions += s.Deletions
		st.Snapshots += s.Snapshots
		st.Prepares += s.Prepares
		st.Commits += s.Commits
		st.Aborts += s.Aborts
		st.V1Markers += s.V1Markers
		st.V2Markers += s.V2Markers
		st.Rollbacks += s.Rollbacks
		if !s.Ended {
			st.Streams++
		}
		if s.HighPreparedSeqNo > st.MaxHPS {
			st.MaxHPS = s.HighPreparedSeqNo
		}
		if s.HighCompletedSeqNo > st.MaxHCS {
			st.MaxHCS = s.HighCompletedSeqNo
		}
		if s.MaxVisibleSeqNo > st.MaxMVS {
			st.MaxMVS = s.MaxVisibleSeqNo
		}
	}
	st.StillPending = len(r.pending)
	st.OrphanResolutions = r.orphanResolutions
	return st
}

// NoteRollback records that the server asked us to roll back this vBucket.
func (r *Recorder) NoteRollback(vbID uint16) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.vb(vbID).Rollbacks++
}

// SetVBUUID records the history branch a stream was opened against.
func (r *Recorder) SetVBUUID(vbID uint16, uuid uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.vb(vbID).VBUUID = uuid
}

// --- gocbcore.StreamObserver ------------------------------------------------

func (r *Recorder) SnapshotMarker(m gocbcore.DcpSnapshotMarker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.vb(m.VbID)
	s.SnapStart = m.StartSeqNo
	s.SnapEnd = m.EndSeqNo
	s.Snapshots++

	// A stream interleaves V1 and V2 markers: V1 carries no durability fields, so
	// they decode as zero. Assigning unconditionally would let every V1 marker
	// erase the counters a V2 marker just delivered. Within a history branch these
	// are monotonic, so keep the high-water mark — which is what the names mean.
	//
	// A rollback moves to a new branch and can legitimately move them backwards;
	// resetVBOnRollback handles that, rather than weakening this rule.
	s.HighPreparedSeqNo = max(s.HighPreparedSeqNo, m.HighPreparedSeqNo)
	s.HighCompletedSeqNo = max(s.HighCompletedSeqNo, m.HighCompletedSeqNo)
	s.MaxVisibleSeqNo = max(s.MaxVisibleSeqNo, m.MaxVisibleSeqNo)
	s.PurgeSeqNo = max(s.PurgeSeqNo, m.PurgeSeqNo)

	s.SnapshotType = m.SnapshotType

	// gocbcore does not expose the marker version, so infer it: a V1 marker
	// cannot carry these fields at all, and a V2 marker on a vBucket holding data
	// always reports a non-zero MaxVisibleSeqNo. An empty vBucket's V2 marker is
	// therefore counted as V1 here — acceptable for a coarse health signal, and
	// the reason this is a diagnostic rather than an assertion.
	if m.MaxVisibleSeqNo > 0 || m.HighCompletedSeqNo > 0 {
		s.V2Markers++
	} else {
		s.V1Markers++
	}
}

func (r *Recorder) Mutation(m gocbcore.DcpMutation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.vb(m.VbID)
	s.Mutations++
	s.LastSeqNo = m.SeqNo
}

func (r *Recorder) Deletion(d gocbcore.DcpDeletion) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.vb(d.VbID)
	s.Deletions++
	s.LastSeqNo = d.SeqNo
}

func (r *Recorder) Expiration(e gocbcore.DcpExpiration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.vb(e.VbID)
	s.Deletions++
	s.LastSeqNo = e.SeqNo
}

func (r *Recorder) End(e gocbcore.DcpStreamEnd, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.vb(e.VbID)
	s.Ended = true
	s.EndErr = err
}

// SeqNoAdvanced tells a filtered consumer that the vBucket moved past seqnos it
// will never be shown. Without honouring it, a consumer's idea of "where am I"
// silently falls behind the server's.
func (r *Recorder) SeqNoAdvanced(a gocbcore.DcpSeqNoAdvanced) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.vb(a.VbID).LastSeqNo = a.SeqNo
}

// Collections and scopes are not exercised yet; the interface still requires them.
func (r *Recorder) CreateCollection(gocbcore.DcpCollectionCreation)     {}
func (r *Recorder) DeleteCollection(gocbcore.DcpCollectionDeletion)     {}
func (r *Recorder) FlushCollection(gocbcore.DcpCollectionFlush)         {}
func (r *Recorder) CreateScope(gocbcore.DcpScopeCreation)               {}
func (r *Recorder) DeleteScope(gocbcore.DcpScopeDeletion)               {}
func (r *Recorder) ModifyCollection(gocbcore.DcpCollectionModification) {}
func (r *Recorder) OSOSnapshot(gocbcore.DcpOSOSnapshot)                 {}
