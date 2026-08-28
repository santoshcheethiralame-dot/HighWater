package checker

import (
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/santoshcheethiralame-dot/highwater/internal/history"
)

// These tests exist because a bug here is not a bug in a tool — it is a false
// claim about somebody else's database. Both directions matter: failing to
// detect a real violation is bad, and reporting one that did not happen is
// worse.

func v(n int64) *int64 { return &n }

// op builds an operation at a given pair of timestamps. Times are small integers
// rather than real nanoseconds; only their order matters.
func op(worker int, kind history.Kind, key string, value *int64,
	invoke, complete int64, outcome history.Outcome) history.Op {
	return history.Op{
		Worker:        worker,
		Kind:          kind,
		Key:           key,
		Value:         value,
		InvokeNanos:   invoke,
		CompleteNanos: complete,
		Outcome:       outcome,
	}
}

func check(t *testing.T, ops []history.Op) porcupine.CheckResult {
	t.Helper()
	model, _ := Build(ops)
	res, _ := Check(model, 10*time.Second)
	return res
}

func TestSequentialHistoryIsLinearizable(t *testing.T) {
	ops := []history.Op{
		op(0, history.KindWrite, "a", v(1), 10, 20, history.OutcomeOK),
		op(0, history.KindRead, "a", v(1), 30, 40, history.OutcomeOK),
		op(0, history.KindWrite, "a", v(2), 50, 60, history.OutcomeOK),
		op(0, history.KindRead, "a", v(2), 70, 80, history.OutcomeOK),
	}
	if got := check(t, ops); got != porcupine.Ok {
		t.Fatalf("clean sequential history = %v, want Ok", got)
	}
}

// TestLostAcknowledgedWriteIsNotLinearizable is the property the whole harness
// exists to detect: a write acknowledged to the client, followed by a read that
// observes an older value, with nothing in between that could explain it.
func TestLostAcknowledgedWriteIsNotLinearizable(t *testing.T) {
	ops := []history.Op{
		op(0, history.KindWrite, "a", v(1), 10, 20, history.OutcomeOK),
		op(0, history.KindWrite, "a", v(2), 30, 40, history.OutcomeOK),
		// The write of 2 succeeded, so no later read may see 1 again.
		op(0, history.KindRead, "a", v(1), 50, 60, history.OutcomeOK),
	}
	if got := check(t, ops); got != porcupine.Illegal {
		t.Fatalf("lost acknowledged write = %v, want Illegal", got)
	}
}

// TestUnknownInitialStateAllowsPriorValues pins the fix for a false positive the
// harness actually produced. The bucket outlives a run, so a key can hold a
// value written earlier that appears nowhere in this history. Starting each
// register at "absent" made that first read unexplainable and reported a clean
// run as a violation.
func TestUnknownInitialStateAllowsPriorValues(t *testing.T) {
	ops := []history.Op{
		// 4515 was written by some earlier run; this history never writes it.
		op(0, history.KindRead, "a", v(4515), 10, 20, history.OutcomeOK),
		op(0, history.KindWrite, "a", v(1), 30, 40, history.OutcomeOK),
		op(0, history.KindRead, "a", v(1), 50, 60, history.OutcomeOK),
	}
	if got := check(t, ops); got != porcupine.Ok {
		t.Fatalf("read of a pre-existing value = %v, want Ok — "+
			"the first observation of a register must be allowed to establish it", got)
	}
}

// TestUnknownStateStillConstrainsLaterReads guards against the fix going too
// far. Once a register has been observed, subsequent reads are constrained
// normally; "unknown" must not become a permanent free pass.
func TestUnknownStateStillConstrainsLaterReads(t *testing.T) {
	ops := []history.Op{
		op(0, history.KindRead, "a", v(100), 10, 20, history.OutcomeOK),
		op(0, history.KindWrite, "a", v(200), 30, 40, history.OutcomeOK),
		op(0, history.KindRead, "a", v(100), 50, 60, history.OutcomeOK),
	}
	if got := check(t, ops); got != porcupine.Illegal {
		t.Fatalf("stale read after an observed write = %v, want Illegal", got)
	}
}

// TestIndeterminateWriteMayHaveApplied: an ambiguous write whose value is later
// observed is consistent — it evidently did apply.
func TestIndeterminateWriteMayHaveApplied(t *testing.T) {
	ops := []history.Op{
		op(0, history.KindWrite, "a", v(1), 10, 20, history.OutcomeOK),
		op(1, history.KindWrite, "a", v(2), 30, 40, history.OutcomeInfo),
		op(0, history.KindRead, "a", v(2), 50, 60, history.OutcomeOK),
	}
	if got := check(t, ops); got != porcupine.Ok {
		t.Fatalf("indeterminate write later observed = %v, want Ok", got)
	}
}

// TestIndeterminateWriteMayNotHaveApplied is the other half, and the reason
// indeterminate operations get an infinite return time. A read after an
// ambiguous write may legitimately still see the older value: the write can be
// linearized after that read, or effectively never.
func TestIndeterminateWriteMayNotHaveApplied(t *testing.T) {
	ops := []history.Op{
		op(0, history.KindWrite, "a", v(1), 10, 20, history.OutcomeOK),
		op(1, history.KindWrite, "a", v(2), 30, 40, history.OutcomeInfo),
		op(0, history.KindRead, "a", v(1), 50, 60, history.OutcomeOK),
	}
	if got := check(t, ops); got != porcupine.Ok {
		t.Fatalf("indeterminate write not observed = %v, want Ok — "+
			"an ambiguous write must be allowed to have never taken effect", got)
	}
}

// TestFailedWriteIsExcluded: a definite failure did not happen, so a later read
// must not be expected to see it, and its presence must not make the history
// illegal.
func TestFailedWriteIsExcluded(t *testing.T) {
	ops := []history.Op{
		op(0, history.KindWrite, "a", v(1), 10, 20, history.OutcomeOK),
		op(1, history.KindWrite, "a", v(2), 30, 40, history.OutcomeFail),
		op(0, history.KindRead, "a", v(1), 50, 60, history.OutcomeOK),
	}
	model, res := Build(ops)
	if res.Excluded != 1 {
		t.Errorf("excluded = %d, want 1", res.Excluded)
	}
	if got, _ := Check(model, 10*time.Second); got != porcupine.Ok {
		t.Fatalf("history with a failed write = %v, want Ok", got)
	}
}

// TestKeysAreCheckedIndependently: a violation on one key must not be masked by,
// or leak into, another. This also exercises the partitioning that makes the
// check tractable at all.
func TestKeysAreCheckedIndependently(t *testing.T) {
	ops := []history.Op{
		op(0, history.KindWrite, "a", v(1), 10, 20, history.OutcomeOK),
		op(0, history.KindWrite, "b", v(1), 10, 20, history.OutcomeOK),
		op(0, history.KindWrite, "b", v(2), 30, 40, history.OutcomeOK),
		op(0, history.KindRead, "b", v(1), 50, 60, history.OutcomeOK), // illegal
		op(0, history.KindRead, "a", v(1), 50, 60, history.OutcomeOK), // fine
	}
	if got := check(t, ops); got != porcupine.Illegal {
		t.Fatalf("violation on one key = %v, want Illegal", got)
	}
}

func TestDeleteMakesRegisterAbsent(t *testing.T) {
	ops := []history.Op{
		op(0, history.KindWrite, "a", v(1), 10, 20, history.OutcomeOK),
		op(0, history.KindDelete, "a", nil, 30, 40, history.OutcomeOK),
		op(0, history.KindRead, "a", nil, 50, 60, history.OutcomeOK), // absent
	}
	if got := check(t, ops); got != porcupine.Ok {
		t.Fatalf("read after delete = %v, want Ok", got)
	}
}

func TestReadAfterDeleteSeeingOldValueIsIllegal(t *testing.T) {
	ops := []history.Op{
		op(0, history.KindWrite, "a", v(1), 10, 20, history.OutcomeOK),
		op(0, history.KindDelete, "a", nil, 30, 40, history.OutcomeOK),
		op(0, history.KindRead, "a", v(1), 50, 60, history.OutcomeOK),
	}
	if got := check(t, ops); got != porcupine.Illegal {
		t.Fatalf("resurrected value after delete = %v, want Illegal", got)
	}
}

// TestConcurrentWritesEitherOrder: overlapping writes may linearize in either
// order, so a read of either value is legal. A model that imposed wall-clock
// order on concurrent operations would wrongly reject one of these.
func TestConcurrentWritesEitherOrder(t *testing.T) {
	for _, observed := range []int64{1, 2} {
		ops := []history.Op{
			op(0, history.KindWrite, "a", v(1), 10, 50, history.OutcomeOK),
			op(1, history.KindWrite, "a", v(2), 20, 60, history.OutcomeOK),
			op(0, history.KindRead, "a", v(observed), 70, 80, history.OutcomeOK),
		}
		if got := check(t, ops); got != porcupine.Ok {
			t.Fatalf("concurrent writes, read observed %d = %v, want Ok", observed, got)
		}
	}
}

func TestBuildCountsIndeterminate(t *testing.T) {
	ops := []history.Op{
		op(0, history.KindWrite, "a", v(1), 10, 20, history.OutcomeOK),
		op(0, history.KindWrite, "a", v(2), 30, 40, history.OutcomeInfo),
		op(0, history.KindWrite, "a", v(3), 50, 60, history.OutcomeFail),
	}
	built, res := Build(ops)
	if res.Indeterminate != 1 {
		t.Errorf("indeterminate = %d, want 1", res.Indeterminate)
	}
	if res.Excluded != 1 {
		t.Errorf("excluded = %d, want 1", res.Excluded)
	}
	if len(built) != 2 {
		t.Errorf("built %d operations, want 2", len(built))
	}
}
