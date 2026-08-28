package workload

import (
	"errors"

	"github.com/couchbase/gocb/v2"
)

// errorIsNotFound reports whether an error means "the document is not there".
//
// Kept separate from history.Classify on purpose. For a write, a
// document-not-found is a real failure of the operation. For a read or a delete
// it is a legitimate observation: the key is absent, which is a valid state of
// the register rather than a fault. Folding the two together would either lose
// read observations or fabricate write failures.
func errorIsNotFound(err error) bool {
	return errors.Is(err, gocb.ErrDocumentNotFound)
}
