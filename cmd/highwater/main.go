// Command highwater is a fault-injection and durability-verification harness for
// Couchbase Server.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/santoshcheethiralame-dot/highwater/internal/config"
	"github.com/santoshcheethiralame-dot/highwater/internal/doctor"
)

const (
	bold  = "\033[1m"
	reset = "\033[0m"
	red   = "\033[31m"
	green = "\033[32m"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	if err := dispatch(os.Args[1], os.Args[2:]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func dispatch(cmd string, args []string) error {
	switch cmd {
	case "doctor":
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		if !doctor.Run(ctx, config.Default()) {
			os.Exit(1)
		}
		return nil

	case "run":
		return runCmd(args)

	case "check":
		return checkCmd(args)

	case "audit":
		return auditCmd(args)

	case "verify":
		return verifyCmd(args)

	case "-h", "--help", "help":
		usage()
		return nil

	default:
		usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, ""+
		"highwater — durability verification for Couchbase Server\n"+
		"\n"+
		"usage:\n"+
		"  highwater doctor    verify the environment, end to end\n"+
		"  highwater run       drive a workload while tapping DCP\n"+
		"\n"+
		"run flags:\n"+
		"  -seed N             reproducible schedule (default: now)\n"+
		"  -workers N          concurrent clients (default 8)\n"+
		"  -duration D         how long to run (default 15s)\n"+
		"  -keys N             distinct keys; fewer means more contention (default 16)\n"+
		"  -durability LEVEL   none | majority | majorityAndPersistActive | persistToMajority\n"+
		"  -out DIR            history directory (default histories)\n"+
		"  -no-tap             skip the DCP tap\n"+
		"\n"+
		"environment:\n"+
		"  HW_NODES   comma-separated node addresses\n"+
		"  HW_USER    cluster username\n"+
		"  HW_PASS    cluster password\n"+
		"  HW_BUCKET  bucket under test\n"+
		"\n"+
		"Settings are read from .highwater.env, written by cluster.sh.\n")
}
