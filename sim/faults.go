package sim

import (
	"fmt"

	"github.com/sankrantisrikar/raft-kv/raft"
)

// injectFaults breaks one thing and plans the next fault.
func (s *Sim) injectFaults() {
	if s.healed {
		return
	}
	target := s.nodes[s.rng.IntN(len(s.nodes))]
	if leader := s.leaderNode(); leader != nil && s.rng.IntN(2) == 0 {
		target = leader // Faults at the leader do the most harm.
	}
	switch s.rng.IntN(7) {
	case 0:
		if target.replica != nil {
			s.crash(target)
			s.restartLater(target)
		}
	case 1, 2:
		s.crashDuringWork(target)
	case 3:
		s.isolate(target.id)
	case 4:
		s.splitInTwo()
	case 5:
		s.blockOneWay(target.id, s.randomNode())
	case 6:
		s.pause(target)
	}
	s.after(s.between(s.cfg.FaultGap/2, s.cfg.FaultGap*3/2), s.injectFaults)
}

// crashDuringWork kills the node at one of its next disk operations or sends.
func (s *Sim) crashDuringWork(n *node) {
	if n.replica == nil || n.crashIn > 0 {
		return
	}
	n.crashIn = 1 + s.rng.IntN(12)
	s.restartLater(n)
}

func (s *Sim) restartLater(n *node) {
	delay := s.between(10*ms, 600*ms)
	if s.rng.IntN(3) == 0 {
		delay = s.between(1*ms, 10*ms) // Back before anyone notices.
	}
	s.after(delay, func() {
		if n.replica == nil {
			s.restart(n)
			return
		}
		if n.crashIn > 0 && !s.healed { // It has not reached the planned point yet.
			s.restartLater(n)
		}
	})
}

// pause freezes a process, as a long garbage collection or a busy machine would. When it
// wakes up, it handles everything that arrived as one batch.
func (s *Sim) pause(n *node) {
	if n.replica == nil {
		return
	}
	s.stats.Pauses++
	n.paused = s.now + s.between(20*ms, 700*ms)
	s.record(Event{Kind: "pause", Node: n.id})
}

func (s *Sim) isolate(id raft.NodeID) {
	s.partition(func(a, b raft.NodeID) bool { return a == id || b == id })
}

func (s *Sim) splitInTwo() {
	side := make([]bool, s.cfg.Nodes+1)
	for i := range side {
		side[i] = s.rng.IntN(2) == 0
	}
	s.partition(func(a, b raft.NodeID) bool { return side[a] != side[b] })
}

func (s *Sim) blockOneWay(from, to raft.NodeID) {
	s.partition(func(a, b raft.NodeID) bool { return a == from && b == to })
}

// partition blocks the chosen links for a while. It replaces an earlier partition.
func (s *Sim) partition(cut func(from, to raft.NodeID) bool) {
	s.stats.Partitions++
	s.blocked = map[[2]raft.NodeID]bool{}
	for _, a := range s.nodeIDs() {
		for _, b := range s.nodeIDs() {
			if a != b && cut(a, b) {
				s.blocked[[2]raft.NodeID{a, b}] = true
			}
		}
	}
	s.record(Event{Kind: "partition", Text: s.describeLinks(), Blocked: s.blockedLinks()})
	current := s.stats.Partitions
	if s.cfg.Script == nil {
		s.after(s.between(50*ms, 1000*ms), func() {
			if s.stats.Partitions == current {
				s.heal()
			}
		})
	}
}

func (s *Sim) heal() {
	s.blocked = map[[2]raft.NodeID]bool{}
	s.record(Event{Kind: "heal"})
}

// healEverything ends the faults. From here on the cluster must make progress.
func (s *Sim) healEverything() {
	s.healed = true
	s.heal()
	for _, n := range s.nodes {
		n.crashIn = 0
		if n.replica == nil {
			s.restart(n)
		}
	}
}

// blockedLinks lists the cut links in a fixed order.
func (s *Sim) blockedLinks() [][2]raft.NodeID {
	var links [][2]raft.NodeID
	for _, a := range s.nodeIDs() {
		for _, b := range s.nodeIDs() {
			if s.blocked[[2]raft.NodeID{a, b}] {
				links = append(links, [2]raft.NodeID{a, b})
			}
		}
	}
	return links
}

func (s *Sim) describeLinks() string {
	text := "blocked:"
	for _, link := range s.blockedLinks() {
		text += fmt.Sprintf(" %d>%d", link[0], link[1])
	}
	return text
}

// leaderNode returns the live leader with the highest term, or nil.
func (s *Sim) leaderNode() *node {
	var best *node
	for _, n := range s.nodes {
		if n.replica == nil || n.replica.Node.Role() != raft.Leader {
			continue
		}
		if best == nil || n.replica.Node.Term() > best.replica.Node.Term() {
			best = n
		}
	}
	return best
}
