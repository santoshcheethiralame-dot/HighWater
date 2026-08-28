package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/santoshcheethiralame-dot/highwater/internal/history"
)

// checkCmd correlates the client history against the protocol record.
//
// This is the first invariant the harness can actually decide, and it is the one
// that motivated the whole design:
//
//	An acknowledged durable write must not be aborted.
//
// Couchbase promises that a durable write which returns success has been
// accepted by a majority. If the DCP stream shows that write being aborted
// instead of committed, and the client was told "ok", the promise was broken.
// If the client was told the outcome was ambiguous, an abort is exactly correct
// behaviour and proves nothing is wrong.
//
// Neither record alone can distinguish those two cases, which is why both are
// kept.
func checkCmd(args []string) error {
	fs := flag.NewFlagSet("check", flag.ExitOnError)
	dir := fs.String("dir", "histories", "directory holding run files")
	seed := fs.Int64("seed", 0, "seed of the run to check (0 = most recent)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	histPath, protoPath, err := locateRun(*dir, *seed)
	if err != nil {
		return err
	}

	proto, err := history.ReadProtocol(protoPath)
	if err != nil {
		return fmt.Errorf("reading protocol record: %w", err)
	}
	ops, hdr, err := readHistory(histPath)
	if err != nil {
		return fmt.Errorf("reading history: %w", err)
	}

	fmt.Printf("%shighwater check%s  seed=%d  %d ops, %d resolutions, %d faults\n\n",
		bold, reset, hdr.Seed, len(ops), len(proto.Resolutions), len(proto.Faults))

	// Index writes by the value they carried. Values are globally unique per run,
	// so this is an exact join: an aborted prepare names the single client
	// operation that issued it. Joining on key alone would only ever be
	// suggestive, since one key sees hundreds of writes.
	writeByValue := map[int64]history.Op{}
	for _, op := range ops {
		if op.Kind == history.KindWrite && op.Value != nil {
			writeByValue[*op.Value] = op
		}
	}

	var aborted []history.Resolution
	for _, r := range proto.Resolutions {
		if r.Aborted {
			aborted = append(aborted, r)
		}
	}

	fmt.Printf("  %-44s %d prepares, %d commits, %d aborts\n",
		"protocol", proto.Prepares, proto.Commits, proto.Aborts)

	// Accounting: every prepare should end up committed, aborted, or still
	// pending. A shortfall means the tap lost messages, which invalidates any
	// conclusion drawn from it — so it is checked before anything else.
	accounted := proto.Commits + proto.Aborts + proto.StillPending
	if accounted != proto.Prepares {
		fmt.Printf("  %sACCOUNTING GAP%s %d prepares vs %d accounted (%d commits + %d aborts + %d pending)\n",
			red, reset, proto.Prepares, accounted, proto.Commits, proto.Aborts, proto.StillPending)
		fmt.Printf("    the tap lost messages; conclusions below are unsafe\n")
	} else {
		fmt.Printf("  %-44s every prepare accounted for\n", "accounting")
	}

	if proto.OrphanResolutions > 0 {
		fmt.Printf("  %-44s %d (resolutions for prepares never seen)\n",
			"orphans", proto.OrphanResolutions)
	}

	// --- I-A: an acknowledged durable write must not be aborted ---
	fmt.Printf("\n  %saborted prepares: %d%s\n", bold, len(aborted), reset)

	var (
		violations int
		explained  int
		unmatched  int
		byOutcome  = map[history.Outcome]int{}
	)
	for _, r := range aborted {
		if !r.HasValue {
			// A delete's prepare carries no body, and anything not written by this
			// harness will not match the document shape.
			unmatched++
			continue
		}
		op, ok := writeByValue[r.Value]
		if !ok {
			// The write predates the tap, or its history record was lost.
			unmatched++
			continue
		}
		byOutcome[op.Outcome]++

		switch op.Outcome {
		case history.OutcomeInfo:
			// Correct behaviour: the client was told the outcome was unknown, and
			// it turned out to be an abort.
			explained++
		case history.OutcomeFail:
			explained++
		case history.OutcomeOK:
			// A genuine durability violation: the server acknowledged the write and
			// then aborted the prepare that carried it.
			violations++
			fmt.Printf("    %sVIOLATION%s vb=%d seqno=%d key=%s value=%d\n",
				red, reset, r.VBucket, r.PreparedSeqNo, r.Key, r.Value)
			fmt.Printf("      client was told %sok%s at %s (worker %d), prepare was aborted\n",
				bold, reset, time.Unix(0, op.CompleteNanos).Format("15:04:05.000"), op.Worker)
		}
	}

	fmt.Printf("    matched to a client write: %d  (%d indeterminate, %d failed, %d acknowledged)\n",
		explained+violations,
		byOutcome[history.OutcomeInfo], byOutcome[history.OutcomeFail], byOutcome[history.OutcomeOK])
	if unmatched > 0 {
		fmt.Printf("    unmatched: %d (deletes, or prepares from before the tap opened)\n", unmatched)
	}
	if violations == 0 && explained > 0 {
		fmt.Printf("    %severy aborted prepare was reported to its client as "+
			"indeterminate or failed%s\n", green, reset)
	}

	// --- I-B: durable write latency ---
	var maxLatency time.Duration
	var slowest history.Resolution
	for _, r := range proto.Resolutions {
		if d := time.Duration(r.LatencyNanos); d > maxLatency {
			maxLatency, slowest = d, r
		}
	}
	if len(proto.Resolutions) > 0 {
		fmt.Printf("\n  %sslowest resolution%s  %s  vb=%d key=%s\n",
			bold, reset, maxLatency.Round(time.Millisecond), slowest.VBucket, slowest.Key)
		fmt.Printf("    consumer-side, includes DCP transit — an upper bound on the\n")
		fmt.Printf("    server's pending window, not a measurement of it\n")
	}

	if len(proto.Faults) > 0 {
		fmt.Printf("\n  %sfaults%s\n", bold, reset)
		for _, f := range proto.Faults {
			fmt.Printf("    %s %s  held %s\n", f.Fault, f.Target,
				f.RecoveredAt.Sub(f.InjectedAt).Round(time.Second))
		}
	}

	fmt.Println()
	if violations > 0 {
		fmt.Printf("%s%s%d suspect abort(s)%s — worth investigating, not yet proven\n",
			bold, red, violations, reset)
		return nil
	}
	fmt.Printf("%s%sno durability violations found%s\n", bold, green, reset)
	return nil
}

func locateRun(dir string, seed int64) (histPath, protoPath string, err error) {
	if seed != 0 {
		histPath = filepath.Join(dir, fmt.Sprintf("run-%d.jsonl", seed))
		protoPath = filepath.Join(dir, fmt.Sprintf("run-%d.protocol.json", seed))
		return histPath, protoPath, nil
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", "", err
	}
	var newest string
	var newestTime time.Time
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".protocol.json") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if info.ModTime().After(newestTime) {
			newest, newestTime = e.Name(), info.ModTime()
		}
	}
	if newest == "" {
		return "", "", fmt.Errorf("no protocol records in %s — run with the tap enabled first", dir)
	}
	protoPath = filepath.Join(dir, newest)
	histPath = strings.TrimSuffix(protoPath, ".protocol.json") + ".jsonl"
	return histPath, protoPath, nil
}

func readHistory(path string) ([]history.Op, history.Header, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, history.Header{}, err
	}
	defer f.Close()

	dec := json.NewDecoder(f)
	var hdr struct {
		Header history.Header `json:"header"`
	}
	if err := dec.Decode(&hdr); err != nil {
		return nil, history.Header{}, err
	}

	var ops []history.Op
	for dec.More() {
		var op history.Op
		if err := dec.Decode(&op); err != nil {
			return nil, hdr.Header, err
		}
		ops = append(ops, op)
	}
	return ops, hdr.Header, nil
}
