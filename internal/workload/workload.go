// Package workload drives concurrent client operations against the cluster and
// records what each one observed.
//
// The model is a set of independent registers, one per key. Every write carries
// a globally unique, monotonically increasing value, so a read can be traced
// back to exactly which write produced it. That is what makes the resulting
// history checkable: with opaque or repeated values a checker cannot tell which
// of several concurrent writes a read observed.
package workload

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/couchbase/gocb/v2"

	"github.com/santoshcheethiralame-dot/highwater/internal/config"
	"github.com/santoshcheethiralame-dot/highwater/internal/history"
)

// Options configures a run.
type Options struct {
	// Seed makes the operation schedule reproducible. Two runs with the same
	// seed issue the same sequence of operations against the same keys, which is
	// what lets a finding be replayed rather than merely described.
	Seed int64

	Workers  int
	Duration time.Duration

	// KeySpace is how many distinct keys to spread operations across. Small
	// keyspaces create contention, which is where the interesting durability
	// interleavings live.
	KeySpace int

	// ReadFraction is the share of operations that are reads, in [0,1].
	ReadFraction float64
	// DeleteFraction is the share that are deletes.
	DeleteFraction float64

	Durability gocb.DurabilityLevel
	Timeout    time.Duration

	// ValueBytes pads each document.
	//
	// Small documents flush faster than they can be produced, so the disk queue
	// stays empty and the window between acknowledgement and persistence never
	// opens. That is what made the first durability-level comparison unable to
	// discriminate between `majority` and `persistToMajority` — there was no
	// memory-only state to lose. Padding is the cheapest way to make the flusher
	// fall behind.
	ValueBytes int

	// pad is derived from ValueBytes when a run starts.
	pad string
}

// DefaultOptions returns a small, contention-heavy workload.
func DefaultOptions(seed int64) Options {
	return Options{
		Seed:           seed,
		Workers:        8,
		Duration:       15 * time.Second,
		KeySpace:       16,
		ReadFraction:   0.35,
		DeleteFraction: 0.05,
		Durability:     gocb.DurabilityLevelMajority,
		Timeout:        5 * time.Second,
	}
}

func durabilityName(l gocb.DurabilityLevel) string {
	switch l {
	case gocb.DurabilityLevelNone:
		return "none"
	case gocb.DurabilityLevelMajority:
		return "majority"
	case gocb.DurabilityLevelMajorityAndPersistOnMaster:
		return "majorityAndPersistActive"
	case gocb.DurabilityLevelPersistToMajority:
		return "persistToMajority"
	default:
		return "unknown"
	}
}

// Result summarises a completed run.
type Result struct {
	Summary    history.Summary
	Elapsed    time.Duration
	Throughput float64
}

type doc struct {
	Value int64  `json:"value"`
	Pad   string `json:"pad,omitempty"`
}

// makePad builds the padding once per run. The content is irrelevant, only the
// size matters, and regenerating it per write would measure the client's
// allocator rather than the server's flusher.
func makePad(n int) string {
	if n <= 0 {
		return ""
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('a' + i%26)
	}
	return string(b)
}

// Run executes the workload and appends every operation to w.
//
// Errors from individual operations are not returned: they are data, recorded in
// the history. Only a failure to set up or to write the history is fatal, since
// that is what would make the run unusable as evidence.
func Run(ctx context.Context, cfg config.Cluster, opts Options, w *history.Writer) (*Result, error) {
	cluster, err := gocb.Connect(cfg.ConnString(), gocb.ClusterOptions{
		Authenticator: gocb.PasswordAuthenticator{Username: cfg.Username, Password: cfg.Password},
	})
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	defer cluster.Close(nil)

	bucket := cluster.Bucket(cfg.Bucket)
	if err := bucket.WaitUntilReady(20*time.Second, nil); err != nil {
		return nil, fmt.Errorf("bucket not ready: %w", err)
	}
	col := bucket.DefaultCollection()

	opts.pad = makePad(opts.ValueBytes)

	runCtx, cancel := context.WithTimeout(ctx, opts.Duration)
	defer cancel()

	var (
		nextValue atomic.Int64
		writeErr  atomic.Pointer[error]
		wg        sync.WaitGroup
	)

	start := time.Now()
	for id := 0; id < opts.Workers; id++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			// Each worker gets its own generator, derived from the run seed, so
			// worker schedules are independent but the run as a whole is
			// reproducible.
			rng := rand.New(rand.NewSource(opts.Seed + int64(worker)*7919))

			for runCtx.Err() == nil {
				op := issue(runCtx, col, worker, opts, rng, &nextValue)
				if err := w.Append(op); err != nil {
					writeErr.Store(&err)
					return
				}
			}
		}(id)
	}
	wg.Wait()

	if e := writeErr.Load(); e != nil {
		return nil, fmt.Errorf("recording history: %w", *e)
	}

	elapsed := time.Since(start)
	n := w.Count()
	return &Result{
		Summary:    history.Summary{Total: n},
		Elapsed:    elapsed,
		Throughput: float64(n) / elapsed.Seconds(),
	}, nil
}

// issue performs one operation and returns its record.
func issue(ctx context.Context, col *gocb.Collection, worker int, opts Options,
	rng *rand.Rand, nextValue *atomic.Int64) history.Op {

	key := fmt.Sprintf("hw::%d", rng.Intn(opts.KeySpace))
	roll := rng.Float64()

	switch {
	case roll < opts.ReadFraction:
		return read(ctx, col, worker, key, opts)
	case roll < opts.ReadFraction+opts.DeleteFraction:
		return remove(ctx, col, worker, key, opts)
	default:
		return write(ctx, col, worker, key, opts, nextValue.Add(1))
	}
}

func write(ctx context.Context, col *gocb.Collection, worker int, key string,
	opts Options, value int64) history.Op {

	op := history.Op{
		Worker:      worker,
		Kind:        history.KindWrite,
		Key:         key,
		Durability:  durabilityName(opts.Durability),
		InvokeNanos: time.Now().UnixNano(),
	}

	res, err := col.Upsert(key, doc{Value: value}, &gocb.UpsertOptions{
		DurabilityLevel: opts.Durability,
		Timeout:         opts.Timeout,
		Context:         ctx,
	})
	op.CompleteNanos = time.Now().UnixNano()
	op.Outcome, op.ErrClass = history.Classify(err)

	if err != nil {
		op.Err = err.Error()
	} else if res != nil {
		op.Cas = uint64(res.Cas())
	}

	// The value is recorded even when the outcome is indeterminate: the checker
	// needs to know *which* value might have landed in order to decide whether a
	// later read is explicable.
	if op.Outcome != history.OutcomeFail {
		v := value
		op.Value = &v
	}
	return op
}

func read(ctx context.Context, col *gocb.Collection, worker int, key string,
	opts Options) history.Op {

	op := history.Op{
		Worker:      worker,
		Kind:        history.KindRead,
		Key:         key,
		InvokeNanos: time.Now().UnixNano(),
	}

	res, err := col.Get(key, &gocb.GetOptions{Timeout: opts.Timeout, Context: ctx})
	op.CompleteNanos = time.Now().UnixNano()

	// A read that finds nothing is a successful observation of "empty", not a
	// failed read. Classify would call it a failure, which is right for a write
	// and wrong here.
	if err != nil && errorIsNotFound(err) {
		op.Outcome = history.OutcomeOK
		return op
	}

	op.Outcome, op.ErrClass = history.Classify(err)
	if err != nil {
		op.Err = err.Error()
		return op
	}

	var d doc
	if err := res.Content(&d); err != nil {
		op.Outcome, op.ErrClass = history.OutcomeInfo, "decode"
		op.Err = err.Error()
		return op
	}
	op.Value = &d.Value
	op.Cas = uint64(res.Cas())
	return op
}

func remove(ctx context.Context, col *gocb.Collection, worker int, key string,
	opts Options) history.Op {

	op := history.Op{
		Worker:      worker,
		Kind:        history.KindDelete,
		Key:         key,
		Durability:  durabilityName(opts.Durability),
		InvokeNanos: time.Now().UnixNano(),
	}

	res, err := col.Remove(key, &gocb.RemoveOptions{
		DurabilityLevel: opts.Durability,
		Timeout:         opts.Timeout,
		Context:         ctx,
	})
	op.CompleteNanos = time.Now().UnixNano()

	// Deleting an absent key is a no-op, not a failure of the system under test.
	if err != nil && errorIsNotFound(err) {
		op.Outcome = history.OutcomeOK
		return op
	}

	op.Outcome, op.ErrClass = history.Classify(err)
	if err != nil {
		op.Err = err.Error()
	} else if res != nil {
		op.Cas = uint64(res.Cas())
	}
	return op
}
