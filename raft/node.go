package raft

import (
	"fmt"
	"slices"
)

// Rand supplies the randomness of election timeouts.
type Rand interface {
	IntN(n int) int
}

// Config describes one node of a cluster with fixed membership.
type Config struct {
	ID             NodeID
	Nodes          []NodeID // All nodes, this one included.
	ElectionTicks  int      // An election timeout is drawn from [ElectionTicks, 2*ElectionTicks).
	HeartbeatTicks int
	MaxBatch       int // Most entries in one Append message.
	Rand           Rand
}

// peer is what a leader knows about another node.
type peer struct {
	id       NodeID
	next     Index  // Next entry to send.
	match    Index  // Highest entry known to be stored there.
	probing  bool   // The logs disagree: find the common point before sending ahead.
	ackRound uint64 // Latest read round this peer has answered.
}

type pendingRead struct {
	id    uint64
	round uint64 // The read may be answered once a majority has answered this round.
}

// Node is one member of the cluster.
type Node struct {
	cfg Config

	// Persistent. Every change is reported in an Output.
	term Term
	vote NodeID
	log  []Entry // log[i].Index == i. log[0] is a placeholder with term 0.

	// Volatile.
	role            Role
	leader          NodeID
	commit          Index
	elapsed         int // Ticks since the election or heartbeat timer was reset.
	electionTimeout int
	votes           map[NodeID]bool // Never iterated: map order is random.

	// Leader only. Peers keep a fixed order.
	peers []*peer
	round uint64
	reads []pendingRead

	out Output
}

// New starts a node from what its disk holds. For a new node that is nothing.
func New(cfg Config, state HardState, entries []Entry) *Node {
	n := &Node{cfg: cfg, term: state.Term, vote: state.Vote, log: make([]Entry, 1, len(entries)+1)}
	n.log = append(n.log, entries...)
	for i, e := range n.log {
		if e.Index != Index(i) {
			panic(fmt.Sprintf("raft: entry %d is stored at position %d", e.Index, i))
		}
	}
	for _, id := range cfg.Nodes {
		if id != cfg.ID {
			n.peers = append(n.peers, &peer{id: id})
		}
	}
	n.resetElectionTimer()
	return n
}

// Tick moves the node's timers forward by one step.
func (n *Node) Tick() Output {
	n.elapsed++
	if n.role == Leader {
		if n.elapsed >= n.cfg.HeartbeatTicks {
			n.elapsed = 0
			n.broadcast()
		}
	} else if n.elapsed >= n.electionTimeout {
		n.campaign()
	}
	return n.takeOutput()
}

// Receive handles a message from another node.
func (n *Node) Receive(m Message) Output {
	if m.Term > n.term {
		n.becomeFollower(m.Term)
	}
	if m.Term < n.term {
		n.answerStale(m)
		return n.takeOutput()
	}
	switch m.Type {
	case Vote:
		n.handleVote(m)
	case VoteReply:
		n.handleVoteReply(m)
	case Append:
		n.handleAppend(m)
	case AppendReply:
		n.handleAppendReply(m)
	}
	return n.takeOutput()
}

// Propose adds commands to the log if this node is the leader. They take consecutive
// indexes that end at LastIndex. They are not committed until they appear in Output.Committed.
func (n *Node) Propose(commands [][]byte) Output {
	if n.role != Leader {
		n.out.NotLeader = true
		return n.takeOutput()
	}
	for _, data := range commands {
		n.appendAsLeader(data)
	}
	for _, p := range n.peers {
		if !p.probing {
			n.sendAppend(p)
		}
	}
	n.advanceCommit()
	return n.takeOutput()
}

// Read asks for permission to answer a linearizable read. The caller chooses the id.
func (n *Node) Read(id uint64) Output {
	if n.role != Leader {
		n.out.NotLeader = true
		return n.takeOutput()
	}
	n.reads = append(n.reads, pendingRead{id: id, round: n.round + 1})
	n.advanceReads()
	return n.takeOutput()
}

// answerStale tells the sender of an old request about the newer term. Old replies are dropped.
func (n *Node) answerStale(m Message) {
	switch m.Type {
	case Vote:
		n.send(Message{Type: VoteReply, To: m.From})
	case Append:
		n.send(Message{Type: AppendReply, To: m.From})
	}
}

func (n *Node) becomeFollower(term Term) {
	if term > n.term {
		n.setHardState(term, None)
		n.leader = None
	}
	if n.role == Leader {
		n.resetElectionTimer() // A leader's timer was counting heartbeats.
	}
	n.role = Follower
	for _, r := range n.reads {
		n.out.FailedReads = append(n.out.FailedReads, r.id)
	}
	n.reads = nil
}

func (n *Node) setHardState(term Term, vote NodeID) {
	n.term, n.vote = term, vote
	n.out.State = &HardState{Term: term, Vote: vote}
}

func (n *Node) resetElectionTimer() {
	n.elapsed = 0
	n.electionTimeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
}

func (n *Node) send(m Message) {
	m.From, m.Term = n.cfg.ID, n.term
	n.out.Messages = append(n.out.Messages, m)
}

func (n *Node) takeOutput() Output {
	out := n.out
	n.out = Output{}
	return out
}

// quorumValue returns the highest value that a majority of the cluster has reached.
func quorumValue[T Index | uint64](values []T) T {
	slices.Sort(values)
	return values[(len(values)-1)/2]
}

func (n *Node) last() Entry { return n.log[len(n.log)-1] }

// The methods below let the caller look at the node. They change nothing.

// ID returns the node's own ID.
func (n *Node) ID() NodeID { return n.cfg.ID }

// Role returns what the node believes it is.
func (n *Node) Role() Role { return n.role }

// Term returns the current term.
func (n *Node) Term() Term { return n.term }

// Leader returns the leader of the current term, or None if it is not known.
func (n *Node) Leader() NodeID { return n.leader }

// CommitIndex returns the highest entry known to be committed.
func (n *Node) CommitIndex() Index { return n.commit }

// LastIndex returns the index of the last entry in the log.
func (n *Node) LastIndex() Index { return n.last().Index }

// Log returns the entries from index 1 on. The caller must not change them.
func (n *Node) Log() []Entry { return n.log[1:len(n.log):len(n.log)] }
