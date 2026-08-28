package nemesis

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestTimerFires(t *testing.T) {
	why, err := Timer{Every: 10 * time.Millisecond}.Wait(context.Background())
	if err != nil {
		t.Fatalf("Timer.Wait() = %v", err)
	}
	if why == "" {
		t.Error("a fired trigger should describe why")
	}
}

func TestTimerRespectsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (Timer{Every: time.Hour}).Wait(ctx); err == nil {
		t.Error("a cancelled context should abort the wait")
	}
}

// TestDiskQueueReportsAnUnmetCondition is the property that separates "the fault
// fired and found nothing" from "the fault never fired". Those look identical in
// output unless the trigger says so, and conflating them turns a test that never
// ran into a test that appears to have passed.
//
// No cluster is present here, so sampling always fails — which is also the case
// worth pinning: a trigger that cannot observe the condition must not silently
// wait forever.
func TestDiskQueueReportsAnUnmetCondition(t *testing.T) {
	d := DiskQueue{
		Node:     "definitely-not-a-container",
		Bucket:   "b",
		Min:      100,
		Poll:     5 * time.Millisecond,
		Deadline: 50 * time.Millisecond,
	}
	_, err := d.Wait(context.Background())
	if err == nil {
		t.Fatal("an unmet condition must be reported, not silently skipped")
	}
	if !strings.Contains(err.Error(), "never reached") {
		t.Errorf("error = %q, want it to say the condition was never reached", err)
	}
}

func TestDiskQueueRespectsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	d := DiskQueue{Node: "x", Bucket: "b", Min: 1, Poll: time.Millisecond, Deadline: time.Hour}
	if _, err := d.Wait(ctx); err == nil {
		t.Error("a cancelled context should abort the wait")
	}
}

// TestPartitionRecoveryRequiresAnAddress pins a fault that would otherwise be
// irreversible. Reconnecting a container without its original IP makes Docker
// allocate a new one while the cluster map still advertises the old, leaving the
// node permanently unreachable — a fault must be reversible exactly, not
// approximately.
func TestPartitionRecoveryRequiresAnAddress(t *testing.T) {
	p := Partition{Node: "hw2", Network: "hw-net"}
	err := p.Recover(context.Background())
	if err == nil {
		t.Fatal("recovering a partition without an IP must fail loudly")
	}
	if !strings.Contains(err.Error(), "no IP") {
		t.Errorf("error = %q, want it to name the missing address", err)
	}
}

func TestFaultsDescribeThemselves(t *testing.T) {
	faults := []Fault{
		Freeze{Node: "hw2"},
		Kill{Node: "hw2"},
		Stop{Node: "hw2"},
		Partition{Node: "hw2", Network: "hw-net", IP: "10.88.0.12"},
	}
	seen := map[string]bool{}
	for _, f := range faults {
		if f.Name() == "" {
			t.Errorf("%T has no name", f)
		}
		if f.Target() != "hw2" {
			t.Errorf("%T targets %q, want hw2", f, f.Target())
		}
		if seen[f.Name()] {
			t.Errorf("duplicate fault name %q — names appear in reports and must distinguish", f.Name())
		}
		seen[f.Name()] = true
	}
}
