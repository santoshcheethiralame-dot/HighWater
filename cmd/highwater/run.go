package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/couchbase/gocb/v2"

	"github.com/santoshcheethiralame-dot/highwater/internal/config"
	"github.com/santoshcheethiralame-dot/highwater/internal/history"
	"github.com/santoshcheethiralame-dot/highwater/internal/nemesis"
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
	faults := fs.String("faults", "", "comma-separated: freeze,kill,stop,partition")
	hold := fs.Duration("hold", 8*time.Second, "how long each fault is held")
	every := fs.Duration("every", 12*time.Second, "gap between faults")
	valueBytes := fs.Int("valuesize", 0,
		"pad each document to this many bytes, to make the flusher fall behind")
	queueMin := fs.Int("queue-min", 0,
		"fire faults once the disk queue reaches this many items, instead of on a timer")
	checkpoint := fs.String("checkpoint", "",
		"resume the tap from this file, and save the new position back to it")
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
	opts.ValueBytes = *valueBytes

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

		var resume map[uint16]observer.ResumePoint
		if *checkpoint != "" {
			resume, err = observer.LoadCheckpoint(*checkpoint, cfg.Bucket)
			if err != nil {
				return fmt.Errorf("loading checkpoint: %w", err)
			}
			if resume != nil {
				fmt.Printf("  resuming from %s (%d vBuckets)\n", *checkpoint, len(resume))
			}
		}
		if err := tap.OpenStreamsFrom(tapCtx, 128, resume); err != nil {
			return fmt.Errorf("open streams: %w", err)
		}
		if n := tap.Recorder.Stats().Rollbacks; n > 0 {
			fmt.Printf("  %s%d vBuckets rolled back on resume%s (%d prepares discarded)\n",
				red, n, reset, tap.Recorder.RolledBackPrepares())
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

	// Faults run concurrently with the workload, on their own clock. The
	// nemesis context is bounded slightly inside the workload duration so the
	// last fault is recovered while clients are still running — that recovery
	// window is where rollback and re-replication become observable.
	var events []nemesis.Event
	var eventsMu sync.Mutex
	nemCtx, stopNemesis := context.WithCancel(ctx)
	defer stopNemesis()

	nemesisDone := make(chan struct{})
	if *faults != "" {
		sched, err := buildSchedule(*faults, *seed, cfg, *hold, *every, *queueMin, opts.Duration)
		if err != nil {
			return err
		}
		fmt.Printf("  nemesis: %s every %s, held %s\n", *faults, *every, *hold)

		go func() {
			defer close(nemesisDone)
			_ = sched.Run(nemCtx, func(ev nemesis.Event) {
				eventsMu.Lock()
				events = append(events, ev)
				eventsMu.Unlock()

				status := "recovered"
				if ev.InjectErr != "" {
					status = "inject failed: " + ev.InjectErr
				} else if ev.RecoverErr != "" {
					status = "RECOVERY FAILED: " + ev.RecoverErr
				}
				why := ev.Why
				if why != "" {
					why = " (" + why + ")"
				}
				fmt.Printf("    [%s] %s %s%s — %s\n",
					ev.InjectedAt.Format("15:04:05"), ev.Fault, ev.Target, why, status)
			})
		}()
	} else {
		close(nemesisDone)
	}

	res, err := workload.Run(ctx, cfg, opts, w)
	stopNemesis()
	<-nemesisDone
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

		// Persist the protocol side so a run can be analysed without re-running
		// the cluster — and so an abort can be traced back to what its client saw.
		protoPath := strings.TrimSuffix(path, ".jsonl") + ".protocol.json"
		proto := history.Protocol{
			Seed:               *seed,
			Prepares:           st.Prepares - before.Prepares,
			Commits:            st.Commits - before.Commits,
			Aborts:             st.Aborts - before.Aborts,
			StillPending:       st.StillPending,
			OrphanResolutions:  st.OrphanResolutions,
			Rollbacks:          st.Rollbacks,
			RolledBackPrepares: tap.Recorder.RolledBackPrepares(),
		}
		for _, r := range tap.Recorder.Resolutions() {
			proto.Resolutions = append(proto.Resolutions, history.Resolution{
				VBucket:       r.VBucket,
				PreparedSeqNo: r.SeqNo,
				CommitSeqNo:   r.CommittedAt,
				Key:           r.Key,
				Value:         r.Value,
				HasValue:      r.HasValue,
				Level:         uint8(r.Level),
				Aborted:       r.Aborted,
				LatencyNanos:  int64(r.Latency),
			})
		}
		eventsMu.Lock()
		for _, e := range events {
			proto.Faults = append(proto.Faults, history.FaultEvent{
				Fault:       e.Fault,
				Target:      e.Target,
				InjectedAt:  e.InjectedAt,
				RecoveredAt: e.RecoveredAt,
				InjectErr:   e.InjectErr,
				RecoverErr:  e.RecoverErr,
			})
		}
		eventsMu.Unlock()

		if err := history.WriteProtocol(protoPath, proto); err != nil {
			return fmt.Errorf("writing protocol record: %w", err)
		}

		// Save the resume position last, so a checkpoint only ever exists for a
		// run whose evidence was written successfully.
		if *checkpoint != "" {
			if err := observer.SaveCheckpoint(*checkpoint, cfg.Bucket,
				tap.Recorder.ResumePoints()); err != nil {
				return fmt.Errorf("saving checkpoint: %w", err)
			}
			fmt.Printf("  checkpoint: %s\n", *checkpoint)
		}
		fmt.Printf("\n  protocol: %s\n", protoPath)
	}

	fmt.Printf("\n  history: %s\n", path)
	return nil
}

// buildSchedule turns a comma-separated fault list into a seeded schedule.
//
// Faults deliberately never target the first node. That node publishes the admin
// UI and is the one cluster.sh talks to, so keeping it up means a wedged run can
// still be diagnosed. It also keeps a stable vantage point for cbstats.
func buildSchedule(spec string, seed int64, cfg config.Cluster,
	hold, every time.Duration, queueMin int, runFor time.Duration) (nemesis.Schedule, error) {

	const network = "hw-net"

	// Node names map positionally onto the configured addresses: hw1 is
	// cfg.Nodes[0] and so on. Partition needs the address to restore it exactly.
	type target struct{ name, ip string }
	var targets []target
	for i, name := range []string{"hw1", "hw2", "hw3"} {
		if i == 0 {
			continue // never fault the node holding the admin UI
		}
		ip := ""
		if i < len(cfg.Nodes) {
			ip = cfg.Nodes[i]
		}
		targets = append(targets, target{name, ip})
	}

	var faults []nemesis.Fault
	for _, name := range strings.Split(spec, ",") {
		name = strings.TrimSpace(name)
		for _, t := range targets {
			node := t.name
			switch name {
			case "freeze":
				faults = append(faults, nemesis.Freeze{Node: node})
			case "kill":
				faults = append(faults, nemesis.Kill{Node: node})
			case "stop":
				faults = append(faults, nemesis.Stop{Node: node})
			case "partition":
				if t.ip == "" {
					return nemesis.Schedule{}, fmt.Errorf(
						"partition needs a configured address for %s", node)
				}
				faults = append(faults, nemesis.Partition{
					Node: node, Network: network, IP: t.ip,
				})
			case "":
			default:
				return nemesis.Schedule{}, fmt.Errorf("unknown fault %q", name)
			}
		}
	}
	if len(faults) == 0 {
		return nemesis.Schedule{}, fmt.Errorf("no faults selected from %q", spec)
	}

	// A timer fires whenever it happens to fire, which for a durability test is
	// almost always an uninteresting moment. Triggering on the disk queue instead
	// waits until there are writes acknowledged in memory but not yet on disk —
	// the only state in which `majority` and `persistToMajority` can differ.
	var trigger nemesis.Trigger = nemesis.Timer{Every: every}
	if queueMin > 0 {
		trigger = nemesis.DiskQueue{
			Node:     "hw1",
			Bucket:   cfg.Bucket,
			User:     cfg.Username,
			Pass:     cfg.Password,
			Min:      queueMin,
			Poll:     150 * time.Millisecond,
			Deadline: runFor,
		}
	}

	return nemesis.Schedule{
		Faults:  faults,
		Hold:    hold,
		Seed:    seed,
		Trigger: trigger,
	}, nil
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
