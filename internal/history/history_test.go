package history

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWriteReadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run.jsonl")
	hdr := Header{
		Seed:       1234,
		StartedAt:  time.Unix(0, 0).UTC(),
		Bucket:     "hw-r1",
		Nodes:      []string{"10.0.0.1", "10.0.0.2"},
		Workers:    4,
		KeySpace:   16,
		Durability: "majority",
	}
	w, err := Create(path, hdr)
	if err != nil {
		t.Fatal(err)
	}

	val := int64(42)
	ops := []Op{
		{Worker: 0, Kind: KindWrite, Key: "a", Value: &val, Outcome: OutcomeOK},
		{Worker: 1, Kind: KindRead, Key: "a", Value: &val, Outcome: OutcomeOK},
		{Worker: 2, Kind: KindWrite, Key: "b", Outcome: OutcomeInfo, ErrClass: "ambiguous_timeout"},
	}
	for _, op := range ops {
		if err := w.Append(op); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	dec := json.NewDecoder(f)
	var gotHdr struct {
		Header Header `json:"header"`
	}
	if err := dec.Decode(&gotHdr); err != nil {
		t.Fatalf("decoding header: %v", err)
	}
	// The seed is what makes a finding reproducible rather than anecdotal, so
	// its survival is the point of the header.
	if gotHdr.Header.Seed != 1234 || gotHdr.Header.Durability != "majority" {
		t.Errorf("header = %+v, want seed 1234 and durability majority", gotHdr.Header)
	}

	var got []Op
	for dec.More() {
		var op Op
		if err := dec.Decode(&op); err != nil {
			t.Fatalf("decoding op %d: %v", len(got), err)
		}
		got = append(got, op)
	}
	if len(got) != 3 {
		t.Fatalf("read %d operations, want 3", len(got))
	}
	for i, op := range got {
		if op.Index != i {
			t.Errorf("op %d has index %d — indices must be assigned in order", i, op.Index)
		}
	}
	if got[0].Value == nil || *got[0].Value != 42 {
		t.Error("the write value did not survive the round trip")
	}
	// An indeterminate write must stay indeterminate on the way back in. Reading
	// it as a failure is exactly the mistake the three-outcome model exists to
	// prevent.
	if got[2].Outcome != OutcomeInfo || got[2].ErrClass != "ambiguous_timeout" {
		t.Errorf("op 2 = %+v, want an indeterminate op with its class intact", got[2])
	}
}

// TestAppendPreservesExistingOperations covers the auditor's read-back. Those
// reads are what let the linearizability checker see loss that only became
// observable after the workload stopped, so appending must not truncate what is
// already recorded.
func TestAppendPreservesExistingOperations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run.jsonl")
	w, err := Create(path, Header{Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(Op{Kind: KindWrite, Key: "a", Outcome: OutcomeOK}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	a, err := Append(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Append(Op{Worker: -1, Kind: KindRead, Key: "a", Outcome: OutcomeOK}); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Count(strings.TrimSpace(string(data)), "\n") + 1
	if lines != 3 {
		t.Fatalf("file has %d lines, want 3 (header + 2 ops) — append must not truncate", lines)
	}
}

// TestFlushMakesOperationsReadable: the summary is computed by re-reading the
// file while the writer is still open, which also verifies what was recorded is
// parseable. Without a flush that read sees a truncated final line.
func TestFlushMakesOperationsReadable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run.jsonl")
	w, err := Create(path, Header{Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	for i := 0; i < 500; i++ {
		if err := w.Append(Op{Kind: KindWrite, Key: "a", Outcome: OutcomeOK}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	dec := json.NewDecoder(f)
	var hdr map[string]any
	if err := dec.Decode(&hdr); err != nil {
		t.Fatal(err)
	}
	n := 0
	for dec.More() {
		var op Op
		if err := dec.Decode(&op); err != nil {
			t.Fatalf("op %d unreadable after flush: %v", n, err)
		}
		n++
	}
	if n != 500 {
		t.Errorf("read %d operations after flush, want 500", n)
	}
}

func TestOpDuration(t *testing.T) {
	op := Op{InvokeNanos: 1000, CompleteNanos: 3000}
	if got := op.Duration(); got != 2000*time.Nanosecond {
		t.Errorf("Duration() = %v, want 2µs", got)
	}
}
