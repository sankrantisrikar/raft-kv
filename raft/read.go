package raft

// advanceReads releases reads that are safe to answer. A read is safe when both hold:
//
//  1. A majority answered a round that started after the read arrived. So this node was
//     still the leader then, and no newer leader had committed anything the read could miss.
//  2. This leader has committed an entry of its own term. Before that, its commit index may
//     be behind what an earlier leader committed.
//
// Everything up to the commit index is in this or an earlier Output, so the caller has
// applied it by the time it answers.
func (n *Node) advanceReads() {
	confirmed := n.confirmedRound()
	if n.log[n.commit].Term == n.term {
		for len(n.reads) > 0 && n.reads[0].round <= confirmed {
			n.out.Reads = append(n.out.Reads, n.reads[0].id)
			n.reads = n.reads[1:]
		}
	}
	// One round at a time: reads that arrive during a round share the next one.
	if len(n.reads) > 0 && n.reads[len(n.reads)-1].round > n.round && confirmed == n.round {
		n.round++
		n.broadcast()
		if len(n.peers) == 0 {
			n.advanceReads()
		}
	}
}

func (n *Node) confirmedRound() uint64 {
	rounds := []uint64{n.round}
	for _, p := range n.peers {
		rounds = append(rounds, p.ackRound)
	}
	return quorumValue(rounds)
}
