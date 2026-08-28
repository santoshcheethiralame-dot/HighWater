// Package checker decides whether a recorded history could have been produced by
// a correct system.
//
// The model is a set of independent registers, one per key. A register holds the
// value of the last write that took effect, or absent. Reads must observe a value
// consistent with some total ordering of the operations that respects real time —
// which is what linearizability means.
//
// Partitioning by key matters for more than tidiness. Porcupine exploits
// P-compositionality: a history is linearizable if and only if each partition is,
// so checking 200 small registers is enormously cheaper than checking one large
// composite state. Without partitioning this would not finish.
package checker

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/santoshcheethiralame-dot/highwater/internal/history"
)

// absent is the register value meaning "no document".
const absent int64 = -1

// unknown is the initial state of every register.
//
// The bucket outlives any single run: keys carry values written by earlier runs,
// which appear nowhere in the history being checked. Starting the model at
// `absent` makes the first read of such a key unexplainable and reports a
// violation that is an artefact of the harness, not a property of the system.
//
// Modelling the initial value as unknown — any first observation is legal and
// establishes the state — says exactly what is true: the register had some value
// we did not record. Every operation after that first observation is constrained
// normally, so almost no checking power is lost.
const unknown int64 = -2

type opKind string

const (
	opWrite  opKind = "w"
	opRead   opKind = "r"
	opDelete opKind = "d"
)

type input struct {
	Key   string
	Kind  opKind
	Value int64
}

// registerModel is the sequential specification a correct system must satisfy.
var registerModel = porcupine.Model{
	Partition: func(h []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range h {
			k := op.Input.(input).Key
			byKey[k] = append(byKey[k], op)
		}
		keys := make([]string, 0, len(byKey))
		for k := range byKey {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},

	Init: func() interface{} { return unknown },

	Step: func(state, in, out interface{}) (bool, interface{}) {
		st := state.(int64)
		i := in.(input)

		switch i.Kind {
		case opWrite:
			// A write always succeeds and sets the register.
			return true, i.Value
		case opDelete:
			return true, absent
		case opRead:
			observed := out.(int64)
			if st == unknown {
				// First observation of a register whose prior value this run did
				// not record. Any value is legal, and it pins the state from here.
				return true, observed
			}
			// A read must observe exactly what the register holds. This is the
			// only rule that can fail, and therefore the only source of a
			// violation.
			return observed == st, st
		}
		return false, st
	},

	DescribeOperation: func(in, out interface{}) string {
		i := in.(input)
		switch i.Kind {
		case opWrite:
			return fmt.Sprintf("write %s = %d", i.Key, i.Value)
		case opDelete:
			return fmt.Sprintf("delete %s", i.Key)
		default:
			v := out.(int64)
			if v == absent {
				return fmt.Sprintf("read %s -> absent", i.Key)
			}
			return fmt.Sprintf("read %s -> %d", i.Key, v)
		}
	},

	DescribeState: func(state interface{}) string {
		switch state.(int64) {
		case absent:
			return "absent"
		case unknown:
			return "unknown (written before this run)"
		}
		return fmt.Sprintf("%d", state.(int64))
	},
}

// Result is the outcome of a linearizability check.
type Result struct {
	Linearizable  bool
	Operations    int
	Indeterminate int
	Excluded      int
	Info          porcupine.LinearizationInfo
}

// Build converts a recorded history into porcupine operations.
//
// Three decisions define what is actually being checked:
//
//   - Failed operations are excluded. They definitely did not take effect, so
//     including them would assert something the system never claimed.
//
//   - Indeterminate operations are included with a return time of infinity.
//     Porcupine may then place their linearization point anywhere from the call
//     to the end of the history — which covers both "it took effect" and, by
//     placing it after every read, "it was never observed". Excluding them
//     instead would make any read of their value inexplicable and manufacture a
//     violation; treating them as failures would do the same.
//
//   - Only successful reads are included. A read that timed out observed
//     nothing, so it constrains nothing.
func Build(ops []history.Op) ([]porcupine.Operation, Result) {
	var (
		out    []porcupine.Operation
		res    Result
		maxEnd int64
	)
	for _, op := range ops {
		if op.CompleteNanos > maxEnd {
			maxEnd = op.CompleteNanos
		}
	}

	for _, op := range ops {
		var in input
		var output interface{} = int64(0)

		switch {
		case op.Kind == history.KindWrite && op.Value != nil:
			in = input{Key: op.Key, Kind: opWrite, Value: *op.Value}
		case op.Kind == history.KindDelete:
			in = input{Key: op.Key, Kind: opDelete}
		case op.Kind == history.KindRead:
			if op.Outcome != history.OutcomeOK {
				res.Excluded++
				continue
			}
			in = input{Key: op.Key, Kind: opRead}
			if op.Value == nil {
				output = absent
			} else {
				output = *op.Value
			}
		default:
			res.Excluded++
			continue
		}

		ret := op.CompleteNanos
		switch op.Outcome {
		case history.OutcomeFail:
			// Definitely did not happen.
			res.Excluded++
			continue
		case history.OutcomeInfo:
			// May or may not have happened: leave it pending forever.
			ret = math.MaxInt64
			res.Indeterminate++
		}

		out = append(out, porcupine.Operation{
			ClientId: op.Worker,
			Input:    in,
			Call:     op.InvokeNanos,
			Output:   output,
			Return:   ret,
		})
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Call < out[j].Call })
	res.Operations = len(out)
	return out, res
}

// Check runs the linearizability check with a time limit.
//
// The limit matters: linearizability checking is NP-hard in general, and a
// history that takes unbounded time to check is indistinguishable from one that
// is being checked incorrectly. A timeout is reported as "unknown", never as
// "linearizable".
func Check(ops []porcupine.Operation, timeout time.Duration) (porcupine.CheckResult, porcupine.LinearizationInfo) {
	return porcupine.CheckOperationsVerbose(registerModel, ops, timeout)
}
