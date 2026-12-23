package sim

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/sankrantisrikar/raft-kv/kv"
)

// outcome is what a client saw. Known is false if the client gave up without an answer:
// the write may have happened, may happen later, or may never happen.
type outcome struct {
	Known  bool
	Result kv.Result
}

// registerModel is the specification: each key is one string that changes one operation at
// a time. It shares no code with the store it judges.
var registerModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		var keys []string // In order of first use, to keep the check deterministic.
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			key := op.Input.(kv.Command).Key
			if _, ok := byKey[key]; !ok {
				keys = append(keys, key)
			}
			byKey[key] = append(byKey[key], op)
		}
		parts := make([][]porcupine.Operation, 0, len(keys))
		for _, key := range keys {
			parts = append(parts, byKey[key])
		}
		return parts
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		value, in, out := state.(string), input.(kv.Command), output.(outcome)
		if out.Result.Stale { // A client never reuses a number, so it must never see this.
			return false, value
		}
		switch in.Op {
		case kv.Get:
			return out.Result.Value == value, value
		case kv.Put:
			return true, in.Value
		case kv.Append:
			return true, value + in.Value
		case kv.CAS:
			swapped := value == in.Expect
			if out.Known && out.Result.OK != swapped {
				return false, value
			}
			if swapped {
				value = in.Value
			}
			return true, value
		}
		return false, value
	},
	DescribeOperation: func(input, output any) string {
		return fmt.Sprintf("%+v -> %+v", input, output)
	},
}

// unknownReturn is the return time of a write without an answer: it may take effect at any
// time after its call.
const unknownReturn = math.MaxInt64

// checkHistory asks Porcupine for an order of the operations that a single copy could have
// produced. It returns undecided if the search took too long.
//
// Writes without an answer make the search slow, because each may fit anywhere. So it first
// leaves out those whose value nobody saw. If the rest has a valid order, so has the whole
// history: put the others at the end. If not, only the check of the whole history counts.
func checkHistory(history []porcupine.Operation) (undecided bool, err error) {
	if check(withoutUnseenWrites(history)) == porcupine.Ok {
		return false, nil
	}
	switch check(history) {
	case porcupine.Ok:
		return false, nil
	case porcupine.Unknown:
		return true, nil
	}
	return false, violated("linearizability", "no order of the %d client operations explains the answers", len(history))
}

func check(history []porcupine.Operation) porcupine.CheckResult {
	return porcupine.CheckOperationsTimeout(registerModel, history, 20*time.Second)
}

func withoutUnseenWrites(history []porcupine.Operation) []porcupine.Operation {
	var seen strings.Builder
	for _, op := range history {
		out := op.Output.(outcome)
		seen.WriteString(" " + out.Result.Value)
		if out.Known && out.Result.OK {
			seen.WriteString(" " + op.Input.(kv.Command).Expect)
		}
	}
	all := seen.String()
	var kept []porcupine.Operation
	for _, op := range history {
		// Values are unique and end with a space, so a value is part of another only if it was appended to.
		if op.Output.(outcome).Known || strings.Contains(all, " "+op.Input.(kv.Command).Value) {
			kept = append(kept, op)
		}
	}
	return kept
}
