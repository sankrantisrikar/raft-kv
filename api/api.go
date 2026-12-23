// Package api is the format that clients and nodes exchange: one JSON object per line.
package api

import (
	"github.com/sankrantisrikar/raft-kv/kv"
	"github.com/sankrantisrikar/raft-kv/raft"
)

// Request asks a node to do something. Op is get, put, append, cas or status.
type Request struct {
	ID     uint64 `json:"id"` // Copied into the answer.
	Op     string `json:"op"`
	Client uint64 `json:"client,omitempty"`
	Seq    uint64 `json:"seq,omitempty"`
	Key    string `json:"key,omitempty"`
	Value  string `json:"value,omitempty"`
	Expect string `json:"expect,omitempty"`
}

// The values of Response.Status.
const (
	Done      = "done"
	NotLeader = "not-leader" // Nothing was done. Ask Leader.
	Retry     = "retry"      // The outcome is not known here. Ask again with the same Seq.
	Invalid   = "invalid"
)

// Response answers one request.
type Response struct {
	ID     uint64      `json:"id"`
	Status string      `json:"status"`
	Value  string      `json:"value,omitempty"`
	OK     bool        `json:"ok"`
	Stale  bool        `json:"stale,omitempty"`
	Leader raft.NodeID `json:"leader,omitempty"`
	Error  string      `json:"error,omitempty"`
	Node   *NodeStatus `json:"node,omitempty"` // Only for status.
}

// NodeStatus describes a running node.
type NodeStatus struct {
	ID     raft.NodeID `json:"id"`
	Role   string      `json:"role"`
	Term   raft.Term   `json:"term"`
	Leader raft.NodeID `json:"leader"`
	Commit raft.Index  `json:"commit"`
	Last   raft.Index  `json:"last"`
	Tail   []Entry     `json:"tail"` // The newest entries, oldest first.
}

// Entry is a log entry in readable form.
type Entry struct {
	Index raft.Index `json:"index"`
	Term  raft.Term  `json:"term"`
	Text  string     `json:"text"`
}

// ParseOp turns the name of a store operation into its code. It returns 0 for other names.
func ParseOp(name string) kv.Op {
	for op := kv.Get; op <= kv.CAS; op++ {
		if op.String() == name {
			return op
		}
	}
	return 0
}

// Describe writes a log entry for people.
func Describe(e raft.Entry) string {
	if len(e.Data) == 0 {
		return "new leader"
	}
	c, err := kv.Decode(e.Data)
	if err != nil {
		return "unreadable"
	}
	if c.Op == kv.CAS {
		return "cas " + c.Key + " " + c.Expect + " to " + c.Value
	}
	return c.Op.String() + " " + c.Key + " " + c.Value
}
