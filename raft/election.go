package raft

// campaign starts an election: a new term, a vote for itself, and a request to all others.
func (n *Node) campaign() {
	n.role = Candidate
	n.leader = None
	n.setHardState(n.term+1, n.cfg.ID)
	n.votes = map[NodeID]bool{n.cfg.ID: true}
	n.resetElectionTimer()
	if n.wonElection() { // A cluster of one.
		n.becomeLeader()
		return
	}
	last := n.last()
	for _, p := range n.peers {
		n.send(Message{Type: Vote, To: p.id, LogIndex: last.Index, LogTerm: last.Term})
	}
}

func (n *Node) wonElection() bool { return len(n.votes) > len(n.cfg.Nodes)/2 }

// handleVote grants at most one vote per term, and only to a candidate whose log is at
// least as up to date. That second check is what keeps committed entries in every later leader.
func (n *Node) handleVote(m Message) {
	last := n.last()
	upToDate := m.LogTerm > last.Term || (m.LogTerm == last.Term && m.LogIndex >= last.Index)
	free := n.vote == None || n.vote == m.From
	granted := free && upToDate
	if granted {
		n.setHardState(n.term, m.From)
		n.resetElectionTimer()
	}
	n.send(Message{Type: VoteReply, To: m.From, OK: granted})
}

func (n *Node) handleVoteReply(m Message) {
	if n.role != Candidate || !m.OK {
		return
	}
	n.votes[m.From] = true
	if n.wonElection() {
		n.becomeLeader()
	}
}

// becomeLeader appends an empty entry. Entries of older terms cannot be committed by
// counting copies, but they become committed together with this one.
func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.cfg.ID
	n.elapsed = 0
	n.round = 0
	for _, p := range n.peers {
		*p = peer{id: p.id, next: n.last().Index + 1}
	}
	n.appendAsLeader(nil)
	n.broadcast()
	n.advanceCommit()
}
