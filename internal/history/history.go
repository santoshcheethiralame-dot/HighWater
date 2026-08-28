// Package history records what a client asked for and what it observed, in a
// form a linearizability checker can consume.
//
// The central decision here is that an operation has three outcomes, not two.
// Couchbase documents four situations in which a durable write's fate is
// genuinely unknown to the client: the client-side timeout elapses; a replica
// fails before the active confirms majority; the active fails during a pending
// SyncWrite; or the active vBucket relocates during a rebalance. In each case
// the write may or may not have committed.
//
// Recording those as failures is the single easiest way to produce a checker
// that reports confident nonsense. A history that says "this write failed" when
// it actually succeeded will manufacture violations that never happened. So an
// indeterminate operation is recorded as such, and the checker is required to
// consider both possibilities.
package history

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
)

// Outcome is what the client learned about an operation.
type Outcome string

const (
	// OutcomeOK means the server acknowledged success.
	OutcomeOK Outcome = "ok"
	// OutcomeFail means the operation definitely did not take effect.
	OutcomeFail Outcome = "fail"
	// OutcomeInfo means the outcome is unknown: it may or may not have taken
	// effect. Jepsen calls this an "info" operation for the same reason.
	OutcomeInfo Outcome = "info"
)

// Kind is the operation performed.
type Kind string

const (
	KindWrite  Kind = "write"
	KindRead   Kind = "read"
	KindDelete Kind = "delete"
)

// Op is one client operation, from invocation to completion.
type Op struct {
	Index  int    `json:"i"`
	Worker int    `json:"w"`
	Kind   Kind   `json:"kind"`
	Key    string `json:"key"`

	// Value written, or read back. Nil for a read that found nothing, and for
	// any write whose outcome was not OK.
	Value *int64 `json:"value,omitempty"`

	Durability string `json:"durability,omitempty"`

	InvokeNanos   int64 `json:"invoke"`
	CompleteNanos int64 `json:"complete"`

	Outcome Outcome `json:"outcome"`

	// ErrClass is a stable, low-cardinality label for grouping; Err is the raw
	// message, kept because the detail is often the interesting part.
	ErrClass string `json:"err_class,omitempty"`
	Err      string `json:"err,omitempty"`

	Cas uint64 `json:"cas,omitempty"`
}

// Duration is how long the operation took.
func (o Op) Duration() time.Duration {
	return time.Duration(o.CompleteNanos - o.InvokeNanos)
}

// Header describes the run, and is the first line of every history file.
//
// Seed is recorded so a run can be replayed exactly. A history without the seed
// that produced it is an anecdote rather than evidence.
type Header struct {
	Version    int       `json:"version"`
	Seed       int64     `json:"seed"`
	StartedAt  time.Time `json:"started_at"`
	Bucket     string    `json:"bucket"`
	Nodes      []string  `json:"nodes"`
	Workers    int       `json:"workers"`
	KeySpace   int       `json:"keyspace"`
	Durability string    `json:"durability"`
	Note       string    `json:"note,omitempty"`
}

// Writer appends operations to a JSONL file.
//
// JSON Lines rather than a single document: a run that is killed mid-flight — by
// a nemesis, or by the machine going down — still leaves every operation up to
// that point readable. Losing the history to a truncated array would defeat the
// purpose of recording it.
type Writer struct {
	mu   sync.Mutex
	f    *os.File
	bw   *bufio.Writer
	enc  *json.Encoder
	n    int
	path string
}

// Create opens path for writing and emits the header line.
func Create(path string, h Header) (*Writer, error) {
	h.Version = 1
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	bw := bufio.NewWriterSize(f, 64*1024)
	enc := json.NewEncoder(bw)

	if err := enc.Encode(struct {
		Header Header `json:"header"`
	}{h}); err != nil {
		f.Close()
		return nil, err
	}

	return &Writer{f: f, bw: bw, enc: enc, path: path}, nil
}

// Append reopens an existing history for further operations.
//
// Used by the auditor to record its read-back into the same file. Those reads
// genuinely happened, after the fault, and a checker that cannot see them cannot
// detect loss that only became observable once the workload had stopped.
func Append(path string) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	bw := bufio.NewWriterSize(f, 32*1024)
	return &Writer{f: f, bw: bw, enc: json.NewEncoder(bw), path: path}, nil
}

// Append records one operation. Safe for concurrent use.
func (w *Writer) Append(op Op) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	op.Index = w.n
	w.n++
	return w.enc.Encode(op)
}

// Count reports how many operations have been appended.
func (w *Writer) Count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.n
}

// Path is the file being written.
func (w *Writer) Path() string { return w.path }

// Flush pushes buffered operations to the file without closing it, so the
// history can be read back while the writer is still open.
func (w *Writer) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.bw.Flush()
}

// Close flushes and syncs. Sync matters for the same reason JSONL does: if the
// machine dies, what was already recorded should survive.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.bw.Flush(); err != nil {
		w.f.Close()
		return err
	}
	if err := w.f.Sync(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}

// Summary is an aggregate view of a history.
type Summary struct {
	Total   int
	OK      int
	Fail    int
	Info    int
	ByClass map[string]int
}

// String renders the summary, leading with the indeterminate count because that
// is the number that decides how much the history can prove.
func (s Summary) String() string {
	return fmt.Sprintf("%d ops: %d ok, %d fail, %d indeterminate", s.Total, s.OK, s.Fail, s.Info)
}
