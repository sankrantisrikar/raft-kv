// Package lincheck decides whether the answers that clients saw could have come from a
// single copy of the data that does one operation at a time. The search is Porcupine's.
package lincheck

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/sankrantisrikar/raft-kv/kv"
)

// Outcome is what a client saw. Known is false if the client gave up without an answer: the
// write may have happened, may happen later, or may never happen.
type Outcome struct {
	Known  bool
	Result kv.Result
}

// History collects the operations of all clients.
type History struct {
	ops []porcupine.Operation
}

// Answered adds an operation with its call and return times.
func (h *History) Answered(c kv.Command, call, ret int64, r kv.Result) {
	h.ops = append(h.ops, porcupine.Operation{
		ClientId: int(c.Client), Input: c, Call: call, Output: Outcome{Known: true, Result: r}, Return: ret,
	})
}

// GaveUp adds an operation without an answer. A write may take effect at any time after its
// call, so its return time is the end of time. A read without an answer says nothing.
func (h *History) GaveUp(c kv.Command, call int64) {
	if c.Op != kv.Get {
		h.ops = append(h.ops, porcupine.Operation{
			ClientId: int(c.Client), Input: c, Call: call, Output: Outcome{}, Return: math.MaxInt64,
		})
	}
}

// Len returns the number of operations.
func (h *History) Len() int { return len(h.ops) }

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
		value, in, out := state.(string), input.(kv.Command), output.(Outcome)
		if out.Result.Stale { // A client never reuses a number, so it must never see this.
			return false, value
		}
		if out.Known && in.Op != kv.CAS && !out.Result.OK {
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

// Verdict is the result of a check.
type Verdict int

// Undecided means that the search took too long.
const (
	Linearizable Verdict = iota + 1
	Broken
	Undecided
)

// Check looks for an order of the operations that a single copy could have produced.
//
// Writes without an answer make the search slow, because each may fit anywhere. So it first
// leaves out those whose value nobody saw. If the rest has a valid order, so has the whole
// history: put the others at the end. If not, only the check of the whole history counts.
func (h *History) Check() Verdict {
	if search(withoutUnseenWrites(h.ops)) == porcupine.Ok {
		return Linearizable
	}
	switch search(h.ops) {
	case porcupine.Ok:
		return Linearizable
	case porcupine.Unknown:
		return Undecided
	}
	return Broken
}

func search(history []porcupine.Operation) porcupine.CheckResult {
	return porcupine.CheckOperationsTimeout(registerModel, history, 20*time.Second)
}

func withoutUnseenWrites(history []porcupine.Operation) []porcupine.Operation {
	var seen strings.Builder
	for _, op := range history {
		out := op.Output.(Outcome)
		seen.WriteString(" " + out.Result.Value)
		if out.Known && out.Result.OK {
			seen.WriteString(" " + op.Input.(kv.Command).Expect)
		}
	}
	all := seen.String()
	var kept []porcupine.Operation
	for _, op := range history {
		// Values are unique and end with a space, so a value is part of another only if it was appended to.
		if op.Output.(Outcome).Known || strings.Contains(all, " "+op.Input.(kv.Command).Value) {
			kept = append(kept, op)
		}
	}
	return kept
}
