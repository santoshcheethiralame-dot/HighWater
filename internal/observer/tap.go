package observer

import (
	"context"
	"fmt"
	"time"

	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"

	"github.com/santoshcheethiralame-dot/highwater/internal/config"
)

// Tap owns a DCP agent and the streams opened through it.
type Tap struct {
	agent    *gocbcore.DCPAgent
	Recorder *Recorder
}

// Open creates a DCP agent against the bucket and waits until it is ready.
//
// The stream name matters operationally: opening a second connection with the
// same name causes the server to close the first one. Callers running concurrent
// taps must pass distinct names.
func Open(ctx context.Context, cfg config.Cluster, streamName string) (*Tap, error) {
	agentCfg := &gocbcore.DCPAgentConfig{}
	if err := agentCfg.FromConnStr(cfg.ConnString()); err != nil {
		return nil, fmt.Errorf("parse conn string: %w", err)
	}
	agentCfg.BucketName = cfg.Bucket
	agentCfg.SecurityConfig.Auth = gocbcore.PasswordAuthProvider{
		Username: cfg.Username,
		Password: cfg.Password,
	}
	// Flow control. Without a buffer size the producer will not throttle, and a
	// slow consumer silently falls behind instead of applying backpressure.
	agentCfg.DCPConfig.BufferSize = 8 * 1024 * 1024

	// These two lines are the whole reason the harness can see anything.
	//
	// A V1 snapshot marker carries only a start and end sequence number. The
	// durability counters live in the V2 marker: V2.0 adds MaxVisibleSeqNo and
	// HighCompletedSeqNo, and V2.2 additionally carries PurgeSeqNo and
	// HighPreparedSeqNo. The default is V1, so without negotiating up the fields
	// are simply absent and decode as zero — no error, no warning, just counters
	// that never advance.
	//
	// Collections must be enabled or the server rejects the negotiation outright
	// with NOT_SUPPORTED. That requirement is not in the documentation; it is a
	// guard in DcpProducer::control(), whose comment explains it exists "to avoid
	// having to deal with purge-seqno from markLegacyDiskSnapshot". gocbcore
	// leaves IoConfig.UseCollections false by default for DCP agents, so this has
	// to be set explicitly.
	//
	// UseSyncWrites is a local patch to gocbcore. The stock library never sends the
	// enable_sync_writes DCP control, without which the server refuses to stream
	// prepare/commit/abort and leaves the marker at V1. See docs/findings/001.
	agentCfg.DCPConfig.UseSyncWrites = true
	agentCfg.IoConfig.UseCollections = true
	agentCfg.DCPConfig.MaxSnapshotMarkerVersion = gocbcore.MaxSnapshotMarkerVersionV2_2

	agent, err := gocbcore.CreateDcpAgent(agentCfg, streamName, memd.DcpOpenFlagProducer)
	if err != nil {
		return nil, fmt.Errorf("create dcp agent: %w", err)
	}

	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(20 * time.Second)
	}
	errCh := make(chan error, 1)
	_, err = agent.WaitUntilReady(deadline, gocbcore.WaitUntilReadyOptions{},
		func(_ *gocbcore.WaitUntilReadyResult, err error) { errCh <- err })
	if err != nil {
		agent.Close()
		return nil, fmt.Errorf("wait until ready: %w", err)
	}
	if err := <-errCh; err != nil {
		agent.Close()
		return nil, fmt.Errorf("agent not ready: %w", err)
	}

	return &Tap{agent: agent, Recorder: NewRecorder()}, nil
}

// OpenStreams opens a stream on every vBucket from the beginning of history.
//
// Equivalent to OpenStreamsFrom with no checkpoint: a zero vBucket UUID means
// "no history preference", which the server always accepts and never rolls back.
// Resuming from a persisted position - where the five rollback cases actually
// bite - is OpenStreamsFrom.
func (t *Tap) OpenStreams(ctx context.Context, numVBuckets int) error {
	return t.OpenStreamsFrom(ctx, numVBuckets, nil)
}

func (t *Tap) Close() error { return t.agent.Close() }
