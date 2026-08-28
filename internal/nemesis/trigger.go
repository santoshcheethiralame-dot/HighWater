package nemesis

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// Triggers decide *when* a fault fires.
//
// A timer fires whenever it happens to fire, which for a durability test means
// almost always at an uninteresting moment. The distinction between `majority`
// (a majority holds the mutation in memory) and `persistToMajority` (a majority
// holds it on disk) exists only in the window between acknowledgement and flush.
// If the disk queue is empty, that window is closed, every acknowledged write is
// already persisted, and killing nodes proves nothing — which is exactly the
// negative result recorded in docs/findings/003.
//
// A condition trigger inverts that: wait until the system is in the state where
// the guarantee could actually be violated, and only then break it.

// Trigger blocks until the moment a fault is worth injecting.
type Trigger interface {
	Name() string
	// Wait returns a description of the observed condition, or an error if it
	// never occurred before the context expired.
	Wait(ctx context.Context) (string, error)
}

// Timer is the trivial trigger: fire after a fixed delay.
type Timer struct{ Every time.Duration }

func (t Timer) Name() string { return "timer" }

func (t Timer) Wait(ctx context.Context) (string, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(t.Every):
		return fmt.Sprintf("after %s", t.Every), nil
	}
}

// DiskQueue fires once a node has at least Min items queued for persistence.
//
// Those items are mutations that have been acknowledged to clients — at
// `majority`, acknowledgement requires only memory — but are not yet on disk.
// Killing the node at that moment is the only way to test whether the level's
// promise actually holds.
type DiskQueue struct {
	Node     string
	Bucket   string
	User     string
	Pass     string
	Min      int
	Poll     time.Duration
	Deadline time.Duration
}

func (d DiskQueue) Name() string { return "disk-queue" }

func (d DiskQueue) Wait(ctx context.Context) (string, error) {
	poll := d.Poll
	if poll <= 0 {
		poll = 200 * time.Millisecond
	}
	deadline := time.Now().Add(d.Deadline)
	best := 0

	for {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if d.Deadline > 0 && time.Now().After(deadline) {
			return "", fmt.Errorf(
				"disk queue never reached %d (peak %d) — the flusher is keeping up, "+
					"so there is no memory-only window to exploit", d.Min, best)
		}

		n, err := d.sample(ctx)
		if err == nil {
			if n > best {
				best = n
			}
			if n >= d.Min {
				return fmt.Sprintf("disk queue %d items on %s", n, d.Node), nil
			}
		}

		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(poll):
		}
	}
}

// sample reads ep_queue_size from the node's KV port.
//
// Port 11210, not 8091: this is a memcached-level statistic, not a management
// one. cbstats against the management port simply fails.
func (d DiskQueue) sample(ctx context.Context) (int, error) {
	cmd := exec.CommandContext(ctx, "docker", "exec", d.Node,
		"/opt/couchbase/bin/cbstats", "127.0.0.1:11210",
		"-u", d.User, "-p", d.Pass, "-b", d.Bucket, "all")
	out, err := cmd.Output()
	if err != nil {
		return 0, err
	}

	for _, line := range strings.Split(string(out), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		if strings.TrimSpace(key) != "ep_queue_size" {
			continue
		}
		n, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			return 0, err
		}
		return n, nil
	}
	return 0, fmt.Errorf("ep_queue_size not present in cbstats output")
}

// PeakDiskQueue samples the disk queue once, for reporting.
func PeakDiskQueue(ctx context.Context, node, bucket, user, pass string) (int, error) {
	return DiskQueue{Node: node, Bucket: bucket, User: user, Pass: pass}.sample(ctx)
}
