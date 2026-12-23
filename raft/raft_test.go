package raft

import (
	"slices"
	"testing"
)

// firstChoice makes every election timeout equal to ElectionTicks.
type firstChoice struct{}

func (firstChoice) IntN(int) int { return 0 }

func newNode(id NodeID, size int, state HardState, terms ...Term) *Node {
	cfg := Config{ID: id, ElectionTicks: 10, HeartbeatTicks: 2, MaxBatch: 100, Rand: firstChoice{}}
	for i := range size {
		cfg.Nodes = append(cfg.Nodes, NodeID(i+1))
	}
	return New(cfg, state, logOf(terms...))
}

// logOf builds a log from the term of each entry.
func logOf(terms ...Term) []Entry {
	var entries []Entry
	for i, term := range terms {
		entries = append(entries, Entry{Index: Index(i + 1), Term: term, Data: []byte{byte(term)}})
	}
	return entries
}

func terms(entries []Entry) []Term {
	var out []Term
	for _, e := range entries {
		out = append(out, e.Term)
	}
	return out
}

// elect makes n the leader of the next term with votes from the given nodes.
func elect(t *testing.T, n *Node, voters ...NodeID) Output {
	t.Helper()
	for n.Role() == Follower {
		n.Tick()
	}
	var out Output
	for _, v := range voters {
		out = n.Receive(Message{Type: VoteReply, From: v, To: n.ID(), Term: n.Term(), OK: true})
	}
	if n.Role() != Leader {
		t.Fatalf("node %d is a %v, want leader", n.ID(), n.Role())
	}
	return out
}

func ack(n *Node, from NodeID, match Index, round uint64) Output {
	return n.Receive(Message{Type: AppendReply, From: from, To: n.ID(), Term: n.Term(), OK: true, Match: match, Round: round})
}

func TestVoteNeedsAnUpToDateLog(t *testing.T) {
	cases := []struct {
		name      string
		lastIndex Index
		lastTerm  Term
		want      bool
	}{
		{"same log", 3, 2, true},
		{"longer log, same last term", 4, 2, true},
		{"shorter log, same last term", 2, 2, false},
		{"longer log, older last term", 9, 1, false},
		{"shorter log, newer last term", 1, 3, true},
	}
	for _, c := range cases {
		n := newNode(1, 3, HardState{Term: 3}, 1, 1, 2)
		out := n.Receive(Message{Type: Vote, From: 2, Term: 4, LogIndex: c.lastIndex, LogTerm: c.lastTerm})
		if got := out.Messages[0].OK; got != c.want {
			t.Errorf("%s: granted = %t, want %t", c.name, got, c.want)
		}
	}
}

func TestOneVotePerTermEvenAfterRestart(t *testing.T) {
	n := newNode(1, 3, HardState{})
	out := n.Receive(Message{Type: Vote, From: 2, Term: 1})
	if !out.Messages[0].OK || out.State == nil || *out.State != (HardState{Term: 1, Vote: 2}) {
		t.Fatalf("the vote must be granted and stored, got %+v", out)
	}
	n = newNode(1, 3, *out.State)
	if n.Receive(Message{Type: Vote, From: 3, Term: 1}).Messages[0].OK {
		t.Error("a second candidate got a vote in the same term")
	}
	if !n.Receive(Message{Type: Vote, From: 2, Term: 1}).Messages[0].OK {
		t.Error("the same candidate must get the same answer again")
	}
}

func TestElectionNeedsAMajority(t *testing.T) {
	n := newNode(1, 5, HardState{})
	for n.Role() != Candidate {
		n.Tick()
	}
	vote := Message{Type: VoteReply, From: 2, Term: 1, OK: true}
	n.Receive(vote)
	n.Receive(vote) // A duplicate is not a second vote.
	if n.Role() != Candidate {
		t.Fatal("two votes of five made a leader")
	}
	vote.From = 3
	n.Receive(vote)
	if n.Role() != Leader {
		t.Fatal("three votes of five did not make a leader")
	}
}

// This is figure 8 of the Raft paper. An entry of term 2 is on a majority, but it was
// counted by a leader of term 4, and a node with an entry of term 3 could still replace it.
func TestOldTermEntryIsNotCommittedByCounting(t *testing.T) {
	n := newNode(1, 5, HardState{Term: 3}, 1, 2)
	elect(t, n, 2, 3) // Term 4. Its own empty entry is at index 3.
	ack(n, 2, 2, 0)
	if out := ack(n, 3, 2, 0); n.CommitIndex() != 0 || len(out.Committed) != 0 {
		t.Fatalf("commit index is %d after counting an old entry, want 0", n.CommitIndex())
	}
	ack(n, 2, 3, 0)
	out := ack(n, 3, 3, 0)
	if want := []Term{1, 2, 4}; !slices.Equal(terms(out.Committed), want) {
		t.Fatalf("committed terms %v, want %v", terms(out.Committed), want)
	}
}

func TestConflictingEntriesAreReplaced(t *testing.T) {
	n := newNode(2, 3, HardState{Term: 3}, 1, 2, 2, 2)
	out := n.Receive(Message{Type: Append, From: 1, Term: 4, LogIndex: 4, LogTerm: 3})
	if reply := out.Messages[0]; reply.OK || reply.Hint != 2 {
		t.Fatalf("want a rejection with hint 2, the start of term 2, got %+v", reply)
	}
	fresh := logOf(1, 3, 3)[1:]
	out = n.Receive(Message{Type: Append, From: 1, Term: 4, LogIndex: 1, LogTerm: 1, Entries: fresh})
	if want := []Term{1, 3, 3}; !slices.Equal(terms(n.Log()), want) {
		t.Fatalf("log terms %v, want %v", terms(n.Log()), want)
	}
	if out.Entries[0].Index != 2 || out.Messages[0].Match != 3 {
		t.Fatalf("want entries stored from 2 on and match 3, got %+v", out)
	}
}

func TestDelayedAppendDoesNotCutTheLog(t *testing.T) {
	n := newNode(2, 3, HardState{Term: 1}, 1, 1, 1)
	out := n.Receive(Message{Type: Append, From: 1, Term: 1, LogIndex: 0, Entries: logOf(1), Commit: 3})
	if n.LastIndex() != 3 || len(out.Entries) != 0 {
		t.Fatal("an old message removed entries that the node had already confirmed")
	}
	if n.CommitIndex() != 1 || out.Messages[0].Match != 1 {
		t.Fatalf("commit %d and match %d, want 1 and 1: the message proved no more", n.CommitIndex(), out.Messages[0].Match)
	}
}

func TestLeaderBringsAShortLogUpToDate(t *testing.T) {
	leader := newNode(1, 3, HardState{Term: 1}, 1, 1, 1, 1, 1)
	follower := newNode(2, 3, HardState{}, 1)
	out := elect(t, leader, 3)
	for range 5 {
		var replies []Message
		for _, m := range out.Messages {
			if m.To == 2 {
				replies = append(replies, follower.Receive(m).Messages...)
			}
		}
		out = Output{}
		for _, m := range replies {
			next := leader.Receive(m)
			out.Messages = append(out.Messages, next.Messages...)
		}
	}
	if !slices.Equal(terms(follower.Log()), terms(leader.Log())) {
		t.Fatalf("follower has terms %v, leader has %v", terms(follower.Log()), terms(leader.Log()))
	}
}

func TestReadWaitsForARoundThatStartedAfterIt(t *testing.T) {
	n := newNode(1, 3, HardState{})
	elect(t, n, 2)
	ack(n, 2, 1, 0) // The empty entry is committed.
	if out := n.Read(7); len(out.Reads) != 0 || out.Messages[0].Round != 1 {
		t.Fatalf("the read must start round 1 and wait, got %+v", out)
	}
	n.Read(8) // Arrives during round 1, so it needs round 2.
	out := ack(n, 2, 1, 1)
	if !slices.Equal(out.Reads, []uint64{7}) {
		t.Fatalf("round 1 released reads %v, want only 7", out.Reads)
	}
	if out := ack(n, 3, 1, 1); len(out.Reads) != 0 {
		t.Fatalf("a late answer to round 1 released %v", out.Reads)
	}
	if out := ack(n, 3, 1, 2); !slices.Equal(out.Reads, []uint64{8}) {
		t.Fatalf("round 2 released reads %v, want 8", out.Reads)
	}
}

func TestReadWaitsForACommitInTheCurrentTerm(t *testing.T) {
	n := newNode(1, 3, HardState{Term: 1}, 1)
	elect(t, n, 2)
	n.Read(7)
	if out := ack(n, 2, 1, 1); len(out.Reads) != 0 {
		t.Fatal("a new leader answered before it knew what was committed")
	}
	if out := ack(n, 2, 2, 1); !slices.Equal(out.Reads, []uint64{7}) {
		t.Fatalf("released %v after the commit, want 7", out.Reads)
	}
}

func TestDeposedLeaderFailsItsReads(t *testing.T) {
	n := newNode(1, 3, HardState{})
	elect(t, n, 2)
	n.Read(7)
	out := n.Receive(Message{Type: Append, From: 3, Term: 9})
	if !slices.Equal(out.FailedReads, []uint64{7}) || n.Role() != Follower {
		t.Fatalf("want read 7 failed and a follower, got %+v and %v", out, n.Role())
	}
	if !n.Read(8).NotLeader || !n.Propose([][]byte{{1}}).NotLeader {
		t.Error("a follower accepted a read or a command")
	}
}

func TestOldTermMessagesChangeNothing(t *testing.T) {
	n := newNode(1, 3, HardState{Term: 5}, 1)
	out := n.Receive(Message{Type: Append, From: 2, Term: 4, LogIndex: 1, LogTerm: 1, Entries: []Entry{{Index: 2, Term: 4}}})
	if n.LastIndex() != 1 || out.Messages[0].OK || out.Messages[0].Term != 5 {
		t.Fatalf("an old leader was obeyed: %+v", out)
	}
}

func TestClusterOfOne(t *testing.T) {
	n := newNode(1, 1, HardState{})
	elect(t, n)
	if out := n.Propose([][]byte{{1}}); len(out.Committed) != 1 {
		t.Fatalf("want the command committed at once, got %+v", out)
	}
	if out := n.Read(1); !slices.Equal(out.Reads, []uint64{1}) {
		t.Fatalf("want the read released at once, got %+v", out)
	}
}

// Messages share memory with the log. Replacing entries must not change a message in flight.
func TestReplacingEntriesLeavesSentMessagesAlone(t *testing.T) {
	n := newNode(1, 3, HardState{Term: 1}, 1, 1)
	elect(t, n, 2)
	out := n.Propose([][]byte{{42}})
	sent := out.Messages[0].Entries
	n.Receive(Message{Type: Append, From: 3, Term: 9, LogIndex: 2, LogTerm: 1, Entries: []Entry{{Index: 3, Term: 9}, {Index: 4, Term: 9}}})
	if last := sent[len(sent)-1]; last.Term != 2 || last.Data[0] != 42 {
		t.Fatalf("a sent message changed to %+v", last)
	}
}
