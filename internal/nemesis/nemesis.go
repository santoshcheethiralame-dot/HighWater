// Package nemesis injects faults into the cluster under test.
//
// Everything here goes through Docker's own API rather than tooling inside the
// container. That is not just convenience: `docker pause` uses the cgroup
// freezer, which suspends every process in the node without killing it, and
// `docker network disconnect` produces a real partition without the container
// needing NET_ADMIN or iptables. Both work against the stock Couchbase image
// with nothing installed.
//
// The freeze is the most interesting fault available, and the one most often
// skipped. A killed node is obviously gone and fails over promptly. A frozen
// node still holds its TCP connections open and its cluster membership, but
// answers nothing — which is precisely the "disk is unresponsive but not
// returning errors" condition Couchbase's own auto-failover documentation calls
// out as a trigger. Bugs that only appear under a slow node never appear under
// a dead one.
package nemesis

import (
	"context"
	"fmt"
	"math/rand"
	"os/exec"
	"strings"
	"time"
)

// Fault is a reversible perturbation of the cluster.
type Fault interface {
	// Name identifies the fault in reports and histories.
	Name() string
	// Target is the node affected.
	Target() string
	// Inject applies the fault.
	Inject(ctx context.Context) error
	// Recover undoes it. Recover must be safe to call even if Inject failed
	// partway, because a harness that leaves a cluster wedged is worse than one
	// that finds nothing.
	Recover(ctx context.Context) error
}

// Event records that a fault was applied, for correlation against the history.
type Event struct {
	Fault       string    `json:"fault"`
	Target      string    `json:"target"`
	InjectedAt  time.Time `json:"injected_at"`
	RecoveredAt time.Time `json:"recovered_at"`
	Why         string    `json:"why,omitempty"`
	InjectErr   string    `json:"inject_err,omitempty"`
	RecoverErr  string    `json:"recover_err,omitempty"`
}

func docker(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "docker", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker %s: %w: %s",
			strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

// --- freeze ----------------------------------------------------------------

// Freeze suspends every process on a node using the cgroup freezer.
//
// The node keeps its TCP connections and cluster membership but stops
// responding. This is the closest reproduction of a stalled or GC-bound node,
// and it is what a hard kill cannot show you.
type Freeze struct{ Node string }

func (f Freeze) Name() string   { return "freeze" }
func (f Freeze) Target() string { return f.Node }

func (f Freeze) Inject(ctx context.Context) error {
	return docker(ctx, "pause", f.Node)
}

func (f Freeze) Recover(ctx context.Context) error {
	// Unpausing a container that is not paused is an error, not a no-op, so a
	// failed recovery here is usually benign. Report it rather than hide it.
	return docker(ctx, "unpause", f.Node)
}

// --- kill ------------------------------------------------------------------

// Kill sends SIGKILL to the node, with no chance to flush or shut down cleanly.
// This is the fault that tests whether an acknowledged durable write really
// survived.
type Kill struct{ Node string }

func (k Kill) Name() string   { return "kill" }
func (k Kill) Target() string { return k.Node }

func (k Kill) Inject(ctx context.Context) error {
	return docker(ctx, "kill", "--signal=SIGKILL", k.Node)
}

func (k Kill) Recover(ctx context.Context) error {
	return docker(ctx, "start", k.Node)
}

// --- partition -------------------------------------------------------------

// Partition detaches a node from the cluster network.
//
// Distinct from Kill in a way that matters: the node keeps running and keeps
// believing it is part of the cluster. Both sides continue to make progress
// according to their own view, which is the condition split-brain protection
// exists for.
type Partition struct {
	Node    string
	Network string

	// IP must be the node's original address. Reconnecting without it makes
	// Docker allocate a fresh one, and the cluster map still advertises the old
	// address — so the node would come back unreachable and stay that way. The
	// fault has to be reversible in the exact sense, not just approximately.
	IP string
}

func (p Partition) Name() string   { return "partition" }
func (p Partition) Target() string { return p.Node }

func (p Partition) Inject(ctx context.Context) error {
	return docker(ctx, "network", "disconnect", p.Network, p.Node)
}

func (p Partition) Recover(ctx context.Context) error {
	if p.IP == "" {
		return fmt.Errorf("partition recovery for %s has no IP to restore", p.Node)
	}
	return docker(ctx, "network", "connect", "--ip", p.IP, p.Network, p.Node)
}

// --- stop ------------------------------------------------------------------

// Stop shuts a node down gracefully, giving Couchbase a chance to flush. The
// contrast with Kill is the point: anything that survives Stop but not Kill was
// only ever durable in memory.
type Stop struct{ Node string }

func (s Stop) Name() string   { return "stop" }
func (s Stop) Target() string { return s.Node }

func (s Stop) Inject(ctx context.Context) error {
	return docker(ctx, "stop", "-t", "10", s.Node)
}

func (s Stop) Recover(ctx context.Context) error {
	return docker(ctx, "start", s.Node)
}

// --- scheduling ------------------------------------------------------------

// Schedule applies faults at intervals, driven by a seed.
//
// Reproducibility is the whole value: a finding that cannot be replayed is an
// anecdote. Same seed and same node list means the same faults against the same
// nodes at the same offsets.
type Schedule struct {
	Faults []Fault
	Hold   time.Duration // how long each fault stays applied
	Seed   int64

	// Trigger decides when each fault fires. A Timer reproduces the original
	// fixed-interval behaviour; a condition trigger such as DiskQueue waits for
	// the system to actually be in a state where the fault could reveal
	// something.
	Trigger Trigger
}

// Run applies faults until the context is cancelled, appending an Event per
// fault to the returned slice via the callback.
//
// A fault is always recovered, including when the context is cancelled while it
// is applied, so a cancelled run does not leave the cluster degraded.
func (s Schedule) Run(ctx context.Context, onEvent func(Event)) error {
	if len(s.Faults) == 0 {
		return nil
	}
	rng := rand.New(rand.NewSource(s.Seed))
	trigger := s.Trigger
	if trigger == nil {
		trigger = Timer{Every: 12 * time.Second}
	}

	for {
		why, err := trigger.Wait(ctx)
		if err != nil {
			// A condition that never occurred is not a failure of the run, but it
			// does mean nothing was tested. Report it rather than exiting quietly.
			if ctx.Err() == nil && onEvent != nil {
				onEvent(Event{Fault: "(none)", Target: "-", InjectedAt: time.Now(),
					RecoveredAt: time.Now(), InjectErr: err.Error()})
			}
			return nil
		}

		f := s.Faults[rng.Intn(len(s.Faults))]
		ev := Event{Fault: f.Name(), Target: f.Target(), InjectedAt: time.Now(), Why: why}

		if err := f.Inject(ctx); err != nil {
			ev.InjectErr = err.Error()
			ev.RecoveredAt = time.Now()
			if onEvent != nil {
				onEvent(ev)
			}
			continue
		}

		select {
		case <-ctx.Done():
		case <-time.After(s.Hold):
		}

		// Recovery uses a fresh context: if the run was cancelled, the parent is
		// already done, and recovery still has to happen.
		recCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 90*time.Second)
		recErr := f.Recover(recCtx)
		cancel()

		ev.RecoveredAt = time.Now()
		if recErr != nil {
			ev.RecoverErr = recErr.Error()
		}
		if onEvent != nil {
			onEvent(ev)
		}

		if ctx.Err() != nil {
			return nil
		}
	}
}
