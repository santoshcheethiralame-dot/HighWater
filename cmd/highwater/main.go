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

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	switch os.Args[1] {
	case "doctor":
		if !doctor.Run(ctx, config.Default()) {
			os.Exit(1)
		}
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, ""+
		"highwater — durability verification for Couchbase Server\n"+
		"\n"+
		"usage:\n"+
		"  highwater doctor    verify the environment, end to end\n"+
		"\n"+
		"environment:\n"+
		"  HW_NODES   comma-separated node hostnames   (default hw1,hw2,hw3)\n"+
		"  HW_USER    cluster username                 (default Administrator)\n"+
		"  HW_PASS    cluster password                 (default highwater)\n"+
		"  HW_BUCKET  bucket under test                (default hw-r1)\n")
}
