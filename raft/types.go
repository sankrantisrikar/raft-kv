// Package raft is the consensus core: a pure state machine.
//
// Each method of Node takes one input (a tick, a message, commands or a read) and
// returns an Output that says what to do next. The package starts no goroutines and
// reads no clock, disk or network, so the same inputs always give the same outputs.
package raft

// Term numbers the periods of leadership. There is at most one leader per term.
type Term uint64

// Index is a position in the log. The first entry has index 1.
type Index uint64

// NodeID names a node. Valid IDs start at 1; None means "nobody" or "unknown".
type NodeID int

// None is the absence of a node.
const None NodeID = 0

// Role is what a node currently believes it is.
type Role uint8

// The three roles of the Raft paper.
const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "candidate", "leader"}[r]
}

// Entry is one command in the log. A new leader appends an entry with no Data.
type Entry struct {
	Index Index
	Term  Term
	Data  []byte
}

// HardState must survive a crash together with the log.
type HardState struct {
	Term Term
	Vote NodeID
}

// MessageType says which of the four Raft messages this is.
type MessageType uint8

// Vote and Append are requests. The other two are their replies.
const (
	Vote MessageType = iota + 1
	VoteReply
	Append
	AppendReply
)

func (t MessageType) String() string {
	return [...]string{"none", "vote", "voteReply", "append", "appendReply"}[t]
}

// Message is sent between nodes. The comments name the types that use each field.
type Message struct {
	Type MessageType
	From NodeID
	To   NodeID
	Term Term

	LogIndex Index   // Vote: sender's last entry. Append: the entry just before Entries.
	LogTerm  Term    // Term of the entry at LogIndex.
	Entries  []Entry // Append
	Commit   Index   // Append: the leader's commit index.
	Round    uint64  // Append, AppendReply: read confirmation round, copied into the reply.

	OK    bool  // Replies: vote granted, or entries stored.
	Match Index // AppendReply with OK: the log is known to match up to here.
	Hint  Index // AppendReply without OK: where the leader should try next.
}

// Output is the work that one input caused. The caller must do it in this order:
// store State and Entries, sync them, send Messages, apply Committed, answer Reads.
type Output struct {
	State       *HardState // Not nil if it changed.
	Entries     []Entry    // To store. They replace everything from Entries[0].Index on.
	Messages    []Message
	Committed   []Entry  // To apply, in order.
	Reads       []uint64 // Reads that may now be answered from the applied state.
	FailedReads []uint64 // Reads that this node can no longer answer.
	NotLeader   bool     // The commands or the read were refused.
}
