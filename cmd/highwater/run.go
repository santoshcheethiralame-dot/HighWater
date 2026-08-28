package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/couchbase/gocb/v2"

	"github.com/santoshcheethiralame-dot/highwater/internal/config"
	"github.com/santoshcheethiralame-dot/highwater/internal/history"
	"github.com/santoshcheethiralame-dot/highwater/internal/observer"
	"github.com/santoshcheethiralame-dot/highwater/internal/workload"
)

// runCmd drives a workload while tapping DCP, and writes both the client-visible
// history and the protocol-level view of the same interval.
//
// Running the two together is the point. The history says what clients believed;
// the tap says what the durability protocol actually did. Neither alone can
// distinguish "the write was never prepared" from "the write was prepared and
// then aborted" — and that distinction is the whole subject.
func runCmd(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	seed := fs.Int64("seed", time.Now().UnixNano(), "seed for a reproducible schedule")
	workers := fs.Int("workers", 8, "concurrent client workers")
	duration := fs.Duration("duration", 15*time.Second, "how long to run")
	keyspace := fs.Int("keys", 16, "distinct keys (smaller means more contention)")
	level := fs.String("durability", "majority",
		"none | majority | majorityAndPersistActive | persistToMajority")
	outDir := fs.String("out", "histories", "directory for history files")
	noTap := fs.Bool("no-tap", false, "skip the DCP tap")
	if err := fs.Parse(args); err != nil {
		return err
	}

	dl, err := parseDurability(*level)
	if err != nil {
		return err
	}

	cfg := config.Default()
	ctx := context.Background()

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(*outDir, fmt.Sprintf("run-%d.jsonl", *seed))

	opts := workload.DefaultOptions(*seed)
	opts.Workers = *workers
	opts.Duration = *duration
	opts.KeySpace = *keyspace
	opts.Durability = dl

	w, err := history.Create(path, history.Header{
		Seed:       *seed,
		StartedAt:  time.Now(),
		Bucket:     cfg.Bucket,
		Nodes:      cfg.Nodes,
		Workers:    opts.Workers,
		KeySpace:   opts.KeySpace,
		Durability: *level,
	})
	if err != nil {
		return err
	}
	defer w.Close()

	fmt.Printf("%shighwater run%s  seed=%d workers=%d keys=%d durability=%s for %s\n\n",
		bold, reset, *seed, opts.Workers, opts.KeySpace, *level, opts.Duration)

	// Start the tap before the workload, so every prepare issued by the workload
	// is observed from the beginning rather than joined in progress.
	var tap *observer.Tap
	if !*noTap {
		tapCtx, cancel := context.WithTimeout(ctx, opts.Duration+60*time.Second)
		defer cancel()

		tap, err = observer.Open(tapCtx, cfg, fmt.Sprintf("highwater-run-%d", *seed))
		if err != nil {
			return fmt.Errorf("open tap: %w", err)
		}
		defer tap.Close()

		if err := tap.OpenStreams(tapCtx, 128); err != nil {
			return fmt.Errorf("open streams: %w", err)
		}
		// Let the backfill drain so the counts that follow describe this run
		// rather than the accumulated past.
		time.Sleep(3 * time.Second)
		fmt.Printf("  tap open on 128 vBuckets\n")
	}

	var before observer.Stats
	if tap != nil {
		before = tap.Recorder.Stats()
	}

	res, err := workload.Run(ctx, cfg, opts, w)
	if err != nil {
		return err
	}

	// Flush before reading back: the summary is computed from the file on disk,
	// which also verifies that what was recorded is parseable.
	if err := w.Flush(); err != nil {
		return fmt.Errorf("flushing history: %w", err)
	}

	summary, err := summarise(path)
	if err != nil {
		return err
	}

	fmt.Printf("\n  %s\n", summary)
	fmt.Printf("  %.0f ops/sec over %s\n", res.Throughput, res.Elapsed.Round(time.Millisecond))

	if len(summary.ByClass) > 0 {
		fmt.Printf("\n  outcomes by class:\n")
		for class, n := range summary.ByClass {
			fmt.Printf("    %-32s %d\n", class, n)
		}
	}

	if tap != nil {
		// Give in-flight resolutions a moment to arrive before reporting, so a
		// commit still in transit is not mistaken for a stuck prepare.
		time.Sleep(2 * time.Second)
		st := tap.Recorder.Stats()
		fmt.Printf("\n  protocol view:\n")
		fmt.Printf("    prepares            %d\n", st.Prepares-before.Prepares)
		fmt.Printf("    commits             %d\n", st.Commits-before.Commits)
		fmt.Printf("    aborts              %d\n", st.Aborts-before.Aborts)
		fmt.Printf("    still pending       %d\n", st.StillPending)
		fmt.Printf("    orphan resolutions  %d\n", st.OrphanResolutions)

		if p, ok := tap.Recorder.OldestPending(); ok {
			fmt.Printf("    oldest pending      vb=%d seqno=%d key=%q age=%s\n",
				p.VBucket, p.SeqNo, p.Key, time.Since(p.FirstSeen).Round(time.Millisecond))
		}
	}

	fmt.Printf("\n  history: %s\n", path)
	return nil
}

func parseDurability(s string) (gocb.DurabilityLevel, error) {
	switch s {
	case "none":
		return gocb.DurabilityLevelNone, nil
	case "majority":
		return gocb.DurabilityLevelMajority, nil
	case "majorityAndPersistActive":
		return gocb.DurabilityLevelMajorityAndPersistOnMaster, nil
	case "persistToMajority":
		return gocb.DurabilityLevelPersistToMajority, nil
	default:
		return 0, fmt.Errorf("unknown durability level %q", s)
	}
}

// summarise re-reads the history from disk rather than tallying in memory, which
// also checks that what was written is parseable.
func summarise(path string) (history.Summary, error) {
	f, err := os.Open(path)
	if err != nil {
		return history.Summary{}, err
	}
	defer f.Close()

	sum := history.Summary{ByClass: map[string]int{}}
	dec := json.NewDecoder(f)

	// First line is the header.
	var hdr struct {
		Header history.Header `json:"header"`
	}
	if err := dec.Decode(&hdr); err != nil {
		return sum, fmt.Errorf("reading header: %w", err)
	}

	for dec.More() {
		var op history.Op
		if err := dec.Decode(&op); err != nil {
			return sum, fmt.Errorf("reading op %d: %w", sum.Total, err)
		}
		sum.Total++
		switch op.Outcome {
		case history.OutcomeOK:
			sum.OK++
		case history.OutcomeFail:
			sum.Fail++
		case history.OutcomeInfo:
			sum.Info++
		}
		if op.ErrClass != "" {
			sum.ByClass[op.ErrClass]++
		}
	}
	return sum, nil
}
