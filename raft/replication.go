package raft

import "fmt"

func (n *Node) appendAsLeader(data []byte) {
	e := Entry{Index: n.last().Index + 1, Term: n.term, Data: data}
	n.log = append(n.log, e)
	n.out.Entries = append(n.out.Entries, e)
}

// broadcast sends every peer the entries it lacks, or an empty message as a heartbeat.
func (n *Node) broadcast() {
	for _, p := range n.peers {
		n.sendAppend(p)
	}
}

func (n *Node) sendAppend(p *peer) {
	prev := n.log[p.next-1]
	end := min(len(n.log), int(p.next)+n.cfg.MaxBatch)
	entries := n.log[p.next:end:end]
	n.send(Message{
		Type: Append, To: p.id,
		LogIndex: prev.Index, LogTerm: prev.Term, Entries: entries,
		Commit: n.commit, Round: n.round,
	})
	if !p.probing {
		p.next += Index(len(entries)) // Assume it arrives. A rejection moves next back.
	}
}

func (n *Node) handleAppend(m Message) {
	n.becomeFollower(m.Term) // A candidate has lost to the sender.
	n.leader = m.From
	n.resetElectionTimer()

	if m.LogIndex > n.last().Index || n.log[m.LogIndex].Term != m.LogTerm {
		n.send(Message{Type: AppendReply, To: m.From, Hint: n.conflictHint(m.LogIndex), Round: m.Round})
		return
	}
	n.storeEntries(m.Entries)

	// Only this much is known to match the leader. Our log may be longer, with entries
	// from an old term after this point.
	matched := m.LogIndex + Index(len(m.Entries))
	n.commitTo(min(m.Commit, matched))
	n.send(Message{Type: AppendReply, To: m.From, OK: true, Match: matched, Round: m.Round})
}

// conflictHint tells the leader where to try next: just after our log if it is too short,
// or else at the start of the term that disagrees.
func (n *Node) conflictHint(at Index) Index {
	if at > n.last().Index {
		return n.last().Index + 1
	}
	first := at
	for first > n.commit+1 && n.log[first-1].Term == n.log[at].Term {
		first--
	}
	return first
}

// storeEntries skips entries that are already here. It cuts the log only at a real
// conflict, because a delayed message may hold less than we have already confirmed.
func (n *Node) storeEntries(entries []Entry) {
	for i, e := range entries {
		if e.Index <= n.last().Index && n.log[e.Index].Term == e.Term {
			continue
		}
		if e.Index <= n.commit {
			panic(fmt.Sprintf("raft: node %d would overwrite committed entry %d", n.cfg.ID, e.Index))
		}
		// The capacity limit forces a copy, so messages that share the old array stay valid.
		n.log = append(n.log[:e.Index:e.Index], entries[i:]...)
		n.out.Entries = entries[i:]
		return
	}
}

func (n *Node) handleAppendReply(m Message) {
	if n.role != Leader {
		return
	}
	p := n.findPeer(m.From)
	p.ackRound = max(p.ackRound, m.Round) // Even a rejection accepts us as leader.
	if m.OK {
		p.match = max(p.match, m.Match)
		p.next = max(p.next, p.match+1)
		p.probing = false
		n.advanceCommit()
		if p.next <= n.last().Index {
			n.sendAppend(p)
		}
	} else if next := max(m.Hint, p.match+1); next < p.next {
		p.next = next
		p.probing = true
		n.sendAppend(p)
	}
	n.advanceReads()
}

func (n *Node) findPeer(id NodeID) *peer {
	for _, p := range n.peers {
		if p.id == id {
			return p
		}
	}
	panic(fmt.Sprintf("raft: message from unknown node %d", id))
}

// advanceCommit commits what a majority has stored, but counts copies only for entries of
// the current term. An older entry on a majority can still be overwritten by a later leader
// (Raft paper, figure 8).
func (n *Node) advanceCommit() {
	stored := []Index{n.last().Index}
	for _, p := range n.peers {
		stored = append(stored, p.match)
	}
	majority := quorumValue(stored)
	if majority > n.commit && n.log[majority].Term == n.term {
		n.commitTo(majority)
		n.advanceReads()
	}
}

func (n *Node) commitTo(index Index) {
	if index > n.commit {
		n.out.Committed = append(n.out.Committed, n.log[n.commit+1:index+1]...)
		n.commit = index
	}
}
