package history

import (
	"errors"
	"fmt"
	"testing"

	"github.com/couchbase/gocb/v2"
)

// The classifier is the single most consequential piece of logic in the harness.
// Getting it wrong in one direction invents violations that never happened; in
// the other it merely weakens the check. These tests pin the asymmetry.

func TestClassifyDefiniteFailures(t *testing.T) {
	cases := []struct {
		err   error
		class string
	}{
		{gocb.ErrUnambiguousTimeout, "unambiguous_timeout"},
		{gocb.ErrDurabilityImpossible, "durability_impossible"},
		{gocb.ErrDurabilityLevelNotAvailable, "durability_level_not_available"},
		{gocb.ErrDurableWriteInProgress, "sync_write_in_progress"},
		{gocb.ErrDocumentExists, "document_exists"},
		{gocb.ErrDocumentNotFound, "document_not_found"},
		{gocb.ErrCasMismatch, "cas_mismatch"},
	}
	for _, c := range cases {
		t.Run(c.class, func(t *testing.T) {
			got, class := Classify(c.err)
			if got != OutcomeFail {
				t.Errorf("Classify(%v) = %q, want %q", c.err, got, OutcomeFail)
			}
			if class != c.class {
				t.Errorf("class = %q, want %q", class, c.class)
			}
		})
	}
}

func TestClassifyIndeterminate(t *testing.T) {
	// Each of these leaves the operation's effect genuinely unknown. Recording
	// any of them as a failure would let a checker assert a write did not happen
	// when it may well have.
	cases := []struct {
		err   error
		class string
	}{
		{gocb.ErrDurabilityAmbiguous, "durability_ambiguous"},
		{gocb.ErrAmbiguousTimeout, "ambiguous_timeout"},
		{gocb.ErrRequestCanceled, "request_canceled"},
		{gocb.ErrTemporaryFailure, "temporary_failure"},
	}
	for _, c := range cases {
		t.Run(c.class, func(t *testing.T) {
			got, class := Classify(c.err)
			if got != OutcomeInfo {
				t.Errorf("Classify(%v) = %q, want %q", c.err, got, OutcomeInfo)
			}
			if class != c.class {
				t.Errorf("class = %q, want %q", class, c.class)
			}
		})
	}
}

// TestClassifyUnknownErrorIsIndeterminate pins the default. An error the
// classifier has never seen must not be treated as a definite failure: the
// operation may have taken effect, and asserting otherwise manufactures
// violations. A weaker check is the correct trade.
func TestClassifyUnknownErrorIsIndeterminate(t *testing.T) {
	got, class := Classify(errors.New("something nobody anticipated"))
	if got != OutcomeInfo {
		t.Fatalf("unknown error classified as %q, want %q — "+
			"an unrecognised error must never be assumed to have failed", got, OutcomeInfo)
	}
	if class != "unknown" {
		t.Errorf("class = %q, want %q", class, "unknown")
	}
}

func TestClassifyNilIsOK(t *testing.T) {
	got, class := Classify(nil)
	if got != OutcomeOK || class != "" {
		t.Errorf("Classify(nil) = (%q, %q), want (ok, \"\")", got, class)
	}
}

// TestClassifyUnwrapsWrappedErrors matters because the SDK wraps its sentinels
// in richer error types carrying operation context. A classifier using == rather
// than errors.Is would fall through to "unknown" for every real error.
func TestClassifyUnwrapsWrappedErrors(t *testing.T) {
	wrapped := fmt.Errorf("upserting doc: %w", gocb.ErrDurabilityAmbiguous)
	got, class := Classify(wrapped)
	if got != OutcomeInfo || class != "durability_ambiguous" {
		t.Errorf("wrapped error = (%q, %q), want (info, durability_ambiguous)", got, class)
	}
}

func TestIsAmbiguous(t *testing.T) {
	if !IsAmbiguous(OutcomeInfo) {
		t.Error("info should be ambiguous")
	}
	for _, o := range []Outcome{OutcomeOK, OutcomeFail} {
		if IsAmbiguous(o) {
			t.Errorf("%q should not be ambiguous", o)
		}
	}
}
