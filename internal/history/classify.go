package history

import (
	"errors"

	"github.com/couchbase/gocb/v2"
)

// Classify maps an SDK error onto one of the three outcomes.
//
// The governing rule is asymmetric, and deliberately so. Misclassifying an
// indeterminate result as a failure lets the checker assert that a write did not
// happen — and if it actually did, the checker reports a violation that never
// occurred. Misclassifying it the other way only makes the check weaker. One
// error invents bugs; the other misses them. Inventing bugs is far worse in a
// tool whose entire output is a claim about someone else's correctness.
//
// So: anything not positively known to have failed is indeterminate, including
// errors this function does not recognise.
func Classify(err error) (Outcome, string) {
	if err == nil {
		return OutcomeOK, ""
	}

	switch {
	// ---- definitely did not take effect ----

	case errors.Is(err, gocb.ErrUnambiguousTimeout):
		// The SDK knows the request never reached a point where it could have
		// been applied.
		return OutcomeFail, "unambiguous_timeout"

	case errors.Is(err, gocb.ErrDurabilityImpossible):
		// Not enough replicas to satisfy the level; the server rejects outright.
		return OutcomeFail, "durability_impossible"

	case errors.Is(err, gocb.ErrDurabilityLevelNotAvailable):
		return OutcomeFail, "durability_level_not_available"

	case errors.Is(err, gocb.ErrDurableWriteInProgress):
		// SYNC_WRITE_IN_PROGRESS: another durable write is pending on this key,
		// so this one was refused rather than queued.
		return OutcomeFail, "sync_write_in_progress"

	case errors.Is(err, gocb.ErrDurableWriteReCommitInProgress):
		return OutcomeFail, "sync_write_recommit_in_progress"

	case errors.Is(err, gocb.ErrDocumentExists):
		return OutcomeFail, "document_exists"

	case errors.Is(err, gocb.ErrDocumentNotFound):
		return OutcomeFail, "document_not_found"

	case errors.Is(err, gocb.ErrCasMismatch):
		return OutcomeFail, "cas_mismatch"

	case errors.Is(err, gocb.ErrDocumentLocked):
		return OutcomeFail, "document_locked"

	// ---- genuinely unknown ----

	case errors.Is(err, gocb.ErrDurabilityAmbiguous):
		// The server explicitly says so: the write may or may not have committed.
		// This is one of the four documented ambiguous cases.
		return OutcomeInfo, "durability_ambiguous"

	case errors.Is(err, gocb.ErrAmbiguousTimeout):
		// The request was in flight when the deadline elapsed.
		return OutcomeInfo, "ambiguous_timeout"

	case errors.Is(err, gocb.ErrTimeout):
		// Generic timeout, with no ambiguity information attached. Treated as
		// unknown rather than assumed failed.
		return OutcomeInfo, "timeout"

	case errors.Is(err, gocb.ErrRequestCanceled):
		// Typically a connection torn down mid-request — exactly what a node
		// being killed looks like from the client side. The request may already
		// have been applied.
		return OutcomeInfo, "request_canceled"

	case errors.Is(err, gocb.ErrTemporaryFailure):
		// Often back-pressure, but it can also surface when a vBucket is moving.
		// Not safe to call a definite failure.
		return OutcomeInfo, "temporary_failure"

	default:
		// Unrecognised. Weaker check, no invented violations.
		return OutcomeInfo, "unknown"
	}
}

// IsAmbiguous reports whether an outcome leaves the operation's effect unknown.
func IsAmbiguous(o Outcome) bool { return o == OutcomeInfo }
