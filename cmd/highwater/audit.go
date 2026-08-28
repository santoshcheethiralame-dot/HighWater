package main

import (
	"errors"
	"flag"
	"fmt"
	"sort"
	"time"

	"github.com/couchbase/gocb/v2"

	"github.com/santoshcheethiralame-dot/highwater/internal/config"
	"github.com/santoshcheethiralame-dot/highwater/internal/history"
)

// auditCmd re-reads the cluster and asks whether every acknowledged write
// survived.
//
// This decides the durability invariants directly, without needing the DCP tap:
//
//	I1  a persistToMajority ack survives SIGKILL of the active node
//	I2  a majority ack survives active failure while a majority still lives
//	I3  data IS lost when the majority is killed before replicating beyond it
//
// The rule it applies, per key:
//
//	find the last write the client was told succeeded. The value now present
//	must be at least that value — unless a later indeterminate write or an
//	acknowledged delete can account for the difference.
//
// Anything lower than the last acknowledged write, with nothing after it that
// could explain the change, means an acknowledged write was lost.
//
// The asymmetry from Classify carries through here. An indeterminate write may
// have landed, so a value *higher* than expected is never a violation — it just
// means an ambiguous write turned out to have succeeded. Only a value that has
// gone backwards is evidence of loss.
func auditCmd(args []string) error {
	fs := flag.NewFlagSet("audit", flag.ExitOnError)
	dir := fs.String("dir", "histories", "directory holding run files")
	seed := fs.Int64("seed", 0, "seed of the run to audit (0 = most recent)")
	bucket := fs.String("bucket", "", "bucket to read back (default: the run's own)")
	record := fs.Bool("record", false,
		"append the read-back to the history, so verify can see post-fault reads")
	if err := fs.Parse(args); err != nil {
		return err
	}

	histPath, _, err := locateRun(*dir, *seed)
	if err != nil {
		return err
	}
	ops, hdr, err := readHistory(histPath)
	if err != nil {
		return err
	}

	cfg := config.Default()
	if *bucket != "" {
		cfg.Bucket = *bucket
	} else if hdr.Bucket != "" {
		cfg.Bucket = hdr.Bucket
	}

	fmt.Printf("%shighwater audit%s  seed=%d bucket=%s  %d ops, durability=%s\n\n",
		bold, reset, hdr.Seed, cfg.Bucket, len(ops), hdr.Durability)

	// Per key: the last acknowledged write, and whether anything after it could
	// legitimately have changed the value.
	type expectation struct {
		ackValue    int64
		ackAt       int64
		haveAck     bool
		laterInfo   int // indeterminate writes after the last ack
		laterDelete bool
	}
	exp := map[string]*expectation{}

	sorted := append([]history.Op(nil), ops...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].CompleteNanos < sorted[j].CompleteNanos
	})

	for _, op := range sorted {
		e, ok := exp[op.Key]
		if !ok {
			e = &expectation{}
			exp[op.Key] = e
		}
		switch {
		case op.Kind == history.KindWrite && op.Outcome == history.OutcomeOK && op.Value != nil:
			e.ackValue, e.ackAt, e.haveAck = *op.Value, op.CompleteNanos, true
			e.laterInfo, e.laterDelete = 0, false
		case op.Kind == history.KindWrite && op.Outcome == history.OutcomeInfo:
			e.laterInfo++
		case op.Kind == history.KindDelete && op.Outcome != history.OutcomeFail:
			// An acknowledged delete legitimately removes the key; an
			// indeterminate one may have.
			e.laterDelete = true
		}
	}

	cluster, err := gocb.Connect(cfg.ConnString(), gocb.ClusterOptions{
		Authenticator: gocb.PasswordAuthenticator{Username: cfg.Username, Password: cfg.Password},
	})
	if err != nil {
		return err
	}
	defer cluster.Close(nil)

	b := cluster.Bucket(cfg.Bucket)
	if err := b.WaitUntilReady(30*time.Second, nil); err != nil {
		return fmt.Errorf("bucket not ready: %w", err)
	}
	col := b.DefaultCollection()

	keys := make([]string, 0, len(exp))
	for k := range exp {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	// The read-back reads are real operations at real times. Recording them into
	// the history is what lets the linearizability checker see loss that only
	// became observable after the workload stopped — precisely the case a
	// within-run check cannot reach.
	var recorded *history.Writer
	if *record {
		recorded, err = history.Append(histPath)
		if err != nil {
			return fmt.Errorf("opening history for append: %w", err)
		}
		defer recorded.Close()
	}

	var checked, lost, explained, missing int
	for _, key := range keys {
		e := exp[key]
		if !e.haveAck {
			continue
		}
		checked++

		var d struct {
			Value int64 `json:"value"`
		}
		invoke := time.Now().UnixNano()
		res, err := col.Get(key, &gocb.GetOptions{Timeout: 10 * time.Second})
		if recorded != nil {
			op := history.Op{
				Worker:        -1, // the auditor, not a workload client
				Kind:          history.KindRead,
				Key:           key,
				InvokeNanos:   invoke,
				CompleteNanos: time.Now().UnixNano(),
				Outcome:       history.OutcomeOK,
			}
			if err == nil {
				var seen struct {
					Value int64 `json:"value"`
				}
				if res.Content(&seen) == nil {
					v := seen.Value
					op.Value = &v
				}
			} else if !errorIsNotFoundGocb(err) {
				op.Outcome, op.ErrClass = history.Classify(err)
			}
			if appendErr := recorded.Append(op); appendErr != nil {
				return fmt.Errorf("recording read-back: %w", appendErr)
			}
		}
		switch {
		case err != nil && errorIsNotFoundGocb(err):
			if e.laterDelete {
				explained++
				continue
			}
			missing++
			fmt.Printf("  %sLOST%s   %-10s acknowledged value %d, key is now absent\n",
				red, reset, key, e.ackValue)
			continue
		case err != nil:
			return fmt.Errorf("reading %s: %w", key, err)
		}
		if err := res.Content(&d); err != nil {
			return fmt.Errorf("decoding %s: %w", key, err)
		}

		switch {
		case d.Value >= e.ackValue:
			// At or beyond the last acknowledged write. An indeterminate write
			// that turned out to succeed lands here, which is fine.
		case e.laterDelete:
			explained++
		case e.laterInfo > 0 && d.Value < e.ackValue:
			// A value that went backwards is not explained by a later
			// indeterminate write: an indeterminate write can only add a value,
			// never restore an older one.
			lost++
			fmt.Printf("  %sLOST%s   %-10s acknowledged %d at %s, cluster now holds %d\n",
				red, reset, key, e.ackValue,
				time.Unix(0, e.ackAt).Format("15:04:05.000"), d.Value)
		default:
			lost++
			fmt.Printf("  %sLOST%s   %-10s acknowledged %d at %s, cluster now holds %d\n",
				red, reset, key, e.ackValue,
				time.Unix(0, e.ackAt).Format("15:04:05.000"), d.Value)
		}
	}

	fmt.Printf("\n  keys with an acknowledged write: %d\n", checked)
	if explained > 0 {
		fmt.Printf("  explained by a later delete:     %d\n", explained)
	}

	total := lost + missing
	fmt.Println()
	if total == 0 {
		fmt.Printf("%s%severy acknowledged write survived%s\n", bold, green, reset)
		return nil
	}
	fmt.Printf("%s%s%d acknowledged write(s) lost%s  (%d regressed, %d absent)\n",
		bold, red, total, reset, lost, missing)
	fmt.Printf("  at durability level %q\n", hdr.Durability)
	return nil
}

func errorIsNotFoundGocb(err error) bool {
	return errors.Is(err, gocb.ErrDocumentNotFound)
}
