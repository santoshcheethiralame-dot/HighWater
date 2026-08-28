// Package doctor verifies that the environment can actually do the things
// Highwater depends on — right up to receiving live SyncWrite counters over DCP.
package doctor

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"time"

	"github.com/couchbase/gocb/v2"

	"github.com/santoshcheethiralame-dot/highwater/internal/cluster"
	"github.com/santoshcheethiralame-dot/highwater/internal/config"
	"github.com/santoshcheethiralame-dot/highwater/internal/observer"
)

const (
	green = "\033[32m"
	red   = "\033[31m"
	dim   = "\033[2m"
	bold  = "\033[1m"
	reset = "\033[0m"
)

type check struct {
	name string
	run  func(context.Context, config.Cluster) (string, error)
}

// Run executes every check in order and reports whether all passed.
func Run(ctx context.Context, cfg config.Cluster) bool {
	checks := []check{
		{"go toolchain", checkGo},
		{"every node reachable", checkNodesReachable},
		{"cluster healthy", checkCluster},
		{"buckets configured", checkBuckets},
		{"durable write (majority)", checkDurableWrite},
		{"DCP tap + SyncWrite counters", checkDCP},
	}

	fmt.Printf("%shighwater doctor%s  %s%s%s\n\n", bold, reset, dim, cfg.ConnString(), reset)

	allOK := true
	for _, c := range checks {
		detail, err := c.run(ctx, cfg)
		if err != nil {
			allOK = false
			fmt.Printf("  %s✗%s %-30s %s\n", red, reset, c.name, err)
			continue
		}
		fmt.Printf("  %s✓%s %-30s %s%s%s\n", green, reset, c.name, dim, detail, reset)
	}

	fmt.Println()
	if allOK {
		fmt.Printf("%s%sall checks passed%s — the environment can observe the durability protocol.\n",
			bold, green, reset)
	} else {
		fmt.Printf("%s%ssome checks failed%s — see above.\n", bold, red, reset)
	}
	return allOK
}

func checkGo(context.Context, config.Cluster) (string, error) {
	return runtime.Version() + " " + runtime.GOOS + "/" + runtime.GOARCH, nil
}

// checkNodesReachable matters more than it looks. A DCP client opens a stream
// per vBucket against whichever node currently hosts that vBucket's active copy,
// so it must reach *every* node directly — not just whichever one answered the
// initial bootstrap. A cluster where only the seed node is reachable will
// bootstrap fine and then fail on roughly two thirds of its streams.
func checkNodesReachable(ctx context.Context, cfg config.Cluster) (string, error) {
	client := &http.Client{Timeout: 5 * time.Second}
	for i, n := range cfg.Nodes {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, cfg.RESTAddr(i)+"/pools", nil)
		if err != nil {
			return "", err
		}
		req.SetBasicAuth(cfg.Username, cfg.Password)
		resp, err := client.Do(req)
		if err != nil {
			return "", fmt.Errorf("%s unreachable: %w", n, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("%s returned %s", n, resp.Status)
		}
	}
	return fmt.Sprintf("%d/%d nodes answered", len(cfg.Nodes), len(cfg.Nodes)), nil
}

func checkCluster(ctx context.Context, cfg config.Cluster) (string, error) {
	pool, err := cluster.New(cfg).Pool(ctx)
	if err != nil {
		return "", err
	}
	healthy, version := 0, ""
	for _, n := range pool.Nodes {
		if n.Status == "healthy" && n.ClusterMembership == "active" {
			healthy++
		}
		version = n.Version
	}
	if healthy != len(cfg.Nodes) {
		return "", fmt.Errorf("%d/%d nodes healthy and active", healthy, len(cfg.Nodes))
	}
	return fmt.Sprintf("%d nodes, %s", healthy, version), nil
}

func checkBuckets(ctx context.Context, cfg config.Cluster) (string, error) {
	c := cluster.New(cfg)
	out := ""
	for _, name := range []string{"hw-r1", "hw-r2"} {
		b, err := c.Bucket(ctx, name)
		if err != nil {
			return "", fmt.Errorf("%s: %w", name, err)
		}
		if vb := b.VBucketCount(); vb != 128 {
			return "", fmt.Errorf("%s has %d vBuckets, expected 128 (Magma)", name, vb)
		}
		out += fmt.Sprintf("%s(r=%d,maj=%d) ", b.Name, b.ReplicaNumber, b.Majority())
	}
	return out + "128 vBuckets", nil
}

func connect(cfg config.Cluster) (*gocb.Cluster, *gocb.Collection, error) {
	c, err := gocb.Connect(cfg.ConnString(), gocb.ClusterOptions{
		Authenticator: gocb.PasswordAuthenticator{Username: cfg.Username, Password: cfg.Password},
	})
	if err != nil {
		return nil, nil, err
	}
	b := c.Bucket(cfg.Bucket)
	if err := b.WaitUntilReady(15*time.Second, nil); err != nil {
		c.Close(nil)
		return nil, nil, err
	}
	return c, b.DefaultCollection(), nil
}

func checkDurableWrite(ctx context.Context, cfg config.Cluster) (string, error) {
	c, col, err := connect(cfg)
	if err != nil {
		return "", err
	}
	defer c.Close(nil)

	key := fmt.Sprintf("highwater::doctor::%d", time.Now().UnixNano())
	start := time.Now()
	if _, err := col.Upsert(key, map[string]any{"probe": true}, &gocb.UpsertOptions{
		DurabilityLevel: gocb.DurabilityLevelMajority,
		Timeout:         10 * time.Second,
	}); err != nil {
		return "", fmt.Errorf("durable upsert: %w", err)
	}
	elapsed := time.Since(start)

	if _, err := col.Get(key, nil); err != nil {
		return "", fmt.Errorf("read back: %w", err)
	}
	_, _ = col.Remove(key, &gocb.RemoveOptions{DurabilityLevel: gocb.DurabilityLevelMajority})
	return fmt.Sprintf("acked in %s", elapsed.Round(time.Millisecond)), nil
}

// checkDCP is the real acceptance test for Phase 0. It writes durably, then taps
// DCP and confirms the snapshot markers carry the durability counters. A
// non-zero HighCompletedSeqNo proves the harness can watch the SyncWrite state
// machine directly rather than infer it from client responses.
func checkDCP(ctx context.Context, cfg config.Cluster) (string, error) {
	c, col, err := connect(cfg)
	if err != nil {
		return "", err
	}
	defer c.Close(nil)

	const n = 64
	stamp := time.Now().UnixNano()
	key := func(i int) string { return fmt.Sprintf("highwater::dcp::%d::%d", stamp, i) }

	tapCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	tap, err := observer.Open(tapCtx, cfg, fmt.Sprintf("highwater-doctor-%d", stamp))
	if err != nil {
		return "", err
	}
	defer tap.Close()

	if err := tap.OpenStreams(tapCtx, 128); err != nil {
		return "", err
	}

	// Order matters. Streaming from seqno 0 makes the producer serve a disk
	// backfill of history whose SyncWrites completed long ago — the durability
	// counters in those markers describe a settled past, not a live protocol.
	// Let the backfill drain first, then write, so what follows is observed in
	// memory as prepare and commit actually happen.
	settle := time.Now().Add(5 * time.Second)
	var last int
	for time.Now().Before(settle) {
		time.Sleep(500 * time.Millisecond)
		cur := tap.Recorder.Stats().Mutations
		if cur == last {
			break
		}
		last = cur
	}
	before := tap.Recorder.Stats()

	for i := 0; i < n; i++ {
		if _, err := col.Upsert(key(i), map[string]any{"i": i}, &gocb.UpsertOptions{
			DurabilityLevel: gocb.DurabilityLevelMajority,
			Timeout:         10 * time.Second,
		}); err != nil {
			return "", fmt.Errorf("write %d: %w", i, err)
		}
	}

	deadline := time.Now().Add(20 * time.Second)
	var st observer.Stats
	for time.Now().Before(deadline) {
		st = tap.Recorder.Stats()
		if st.Commits-before.Commits >= n {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}

	for i := 0; i < n; i++ {
		_, _ = col.Remove(key(i), nil)
	}

	// Deliberately not asserting on live Mutation callbacks. With sync writes
	// negotiated, a durable write is streamed as prepare then commit — opcodes
	// gocbcore does not decode — so the mutation count is the wrong signal. What
	// matters is whether the marker carries the durability counters at all.

	prepares := st.Prepares - before.Prepares
	commits := st.Commits - before.Commits
	aborts := st.Aborts - before.Aborts

	switch {
	case st.Snapshots == 0:
		return "", fmt.Errorf("no snapshot markers received")
	case prepares == 0:
		return "", fmt.Errorf("no DCP prepares observed after %d durable writes — "+
			"sync writes not negotiated, or prepare decoding inactive", n)
	case commits == 0:
		return "", fmt.Errorf("saw %d prepares but no commits", prepares)
	case commits < n:
		return "", fmt.Errorf("saw %d prepares, %d commits, expected %d (%d aborts, %d pending, "+
			"%d streams open of %d vbuckets, %d rollbacks, %d orphans)",
			prepares, commits, n, aborts, st.StillPending,
			st.Streams, st.VBuckets, st.Rollbacks, st.OrphanResolutions)
	}

	var slowest time.Duration
	for _, r := range tap.Recorder.Resolutions() {
		if r.Latency > slowest {
			slowest = r.Latency
		}
	}

	return fmt.Sprintf("%d prepares -> %d commits (%d aborts), slowest %s, %d pending, %d orphans",
		prepares, commits, aborts, slowest.Round(time.Millisecond),
		st.StillPending, st.OrphanResolutions), nil
}
