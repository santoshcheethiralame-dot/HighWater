package history

import (
	"bufio"
	"encoding/json"
	"os"
	"time"
)

// The protocol file is the second half of a run's evidence. The history says
// what clients believed; this says what the durability protocol did. Keeping
// them in separate files, both keyed by seed, means either can be re-read or
// re-analysed without re-running the cluster.
//
// The correlation they enable is the point of the whole harness: an abort behind
// an ambiguous client response is correct behaviour, while an abort behind an
// acknowledged success is a durability violation. Neither file alone can tell
// those apart.

// Resolution is a prepare and how it ended, as seen on the DCP stream.
type Resolution struct {
	VBucket       uint16 `json:"vb"`
	PreparedSeqNo uint64 `json:"prepared_seqno"`
	CommitSeqNo   uint64 `json:"commit_seqno,omitempty"`
	Key           string `json:"key"`
	Value         int64  `json:"value,omitempty"`
	HasValue      bool   `json:"has_value,omitempty"`
	Level         uint8  `json:"level"`
	Aborted       bool   `json:"aborted"`
	LatencyNanos  int64  `json:"latency"`
}

// FaultEvent is one injected fault.
type FaultEvent struct {
	Fault       string    `json:"fault"`
	Target      string    `json:"target"`
	InjectedAt  time.Time `json:"injected_at"`
	RecoveredAt time.Time `json:"recovered_at"`
	InjectErr   string    `json:"inject_err,omitempty"`
	RecoverErr  string    `json:"recover_err,omitempty"`
}

// Protocol is the protocol-side record of a run.
type Protocol struct {
	Seed        int64        `json:"seed"`
	Resolutions []Resolution `json:"resolutions"`
	Faults      []FaultEvent `json:"faults"`

	Prepares           int `json:"prepares"`
	Commits            int `json:"commits"`
	Aborts             int `json:"aborts"`
	StillPending       int `json:"still_pending"`
	OrphanResolutions  int `json:"orphan_resolutions"`
	Rollbacks          int `json:"rollbacks"`
	RolledBackPrepares int `json:"rolled_back_prepares"`
}

// WriteProtocol saves the protocol record beside the history.
func WriteProtocol(path string, p Protocol) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	bw := bufio.NewWriter(f)
	enc := json.NewEncoder(bw)
	enc.SetIndent("", "  ")
	if err := enc.Encode(p); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	return f.Sync()
}

// ReadProtocol loads a protocol record.
func ReadProtocol(path string) (Protocol, error) {
	var p Protocol
	f, err := os.Open(path)
	if err != nil {
		return p, err
	}
	defer f.Close()
	return p, json.NewDecoder(f).Decode(&p)
}
