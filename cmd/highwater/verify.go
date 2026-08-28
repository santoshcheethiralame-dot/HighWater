package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/santoshcheethiralame-dot/highwater/internal/checker"
)

// verifyCmd checks a recorded history for linearizability.
//
// This is the strongest claim the harness can make about a run, and also the
// most easily overstated. Three outcomes are possible and they are not two:
//
//	Ok       every operation can be placed in a total order consistent with
//	         real time — no violation exists in this history
//	Illegal  no such order exists — a genuine violation
//	Unknown  the checker ran out of time and neither could be established
//
// Unknown is reported as unknown. Collapsing it into "passed" would be the
// single easiest way to make this tool lie.
func verifyCmd(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	dir := fs.String("dir", "histories", "directory holding run files")
	seed := fs.Int64("seed", 0, "seed of the run to verify (0 = most recent)")
	timeout := fs.Duration("timeout", 60*time.Second, "give up after this long")
	viz := fs.String("viz", "", "write an interactive visualization to this HTML file")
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

	model, built := checker.Build(ops)

	fmt.Printf("%shighwater verify%s  seed=%d durability=%s\n\n",
		bold, reset, hdr.Seed, hdr.Durability)
	fmt.Printf("  recorded operations   %d\n", len(ops))
	fmt.Printf("  checked               %d\n", built.Operations)
	fmt.Printf("  indeterminate         %d  (linearization point may fall anywhere after the call)\n",
		built.Indeterminate)
	fmt.Printf("  excluded              %d  (definite failures, and reads that observed nothing)\n",
		built.Excluded)

	start := time.Now()
	result, info := checker.Check(model, *timeout)
	elapsed := time.Since(start)

	fmt.Printf("\n  checked in %s\n\n", elapsed.Round(time.Millisecond))

	if *viz != "" {
		if err := writeViz(*viz, info); err != nil {
			return fmt.Errorf("writing visualization: %w", err)
		}
		fmt.Printf("  visualization: %s\n\n", *viz)
	}

	switch result {
	case porcupine.Ok:
		fmt.Printf("%s%slinearizable%s — every operation fits a total order consistent with real time\n",
			bold, green, reset)
		return nil
	case porcupine.Illegal:
		fmt.Printf("%s%sNOT LINEARIZABLE%s — no valid total order exists for this history\n",
			bold, red, reset)
		if *viz == "" {
			fmt.Printf("  re-run with -viz out.html to see where it breaks\n")
		}
		return nil
	default:
		fmt.Printf("%s%sunknown%s — the checker hit its %s limit before deciding\n",
			bold, reset, reset, *timeout)
		fmt.Printf("  this is NOT a pass. Raise -timeout, or shrink the run.\n")
		return nil
	}
}

func writeViz(path string, info porcupine.LinearizationInfo) error {
	if !strings.HasSuffix(path, ".html") {
		path += ".html"
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return porcupine.Visualize(checker.Model(), info, f)
}
