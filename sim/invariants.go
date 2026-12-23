package sim

import (
	"bytes"
	"fmt"

	"github.com/sankrantisrikar/raft-kv/raft"
	"github.com/sankrantisrikar/raft-kv/replica"
)

// Violation is a broken promise, found by the simulator.
type Violation struct {
	Rule   string `json:"rule"`
	Detail string `json:"detail"`
}

func (v *Violation) Error() string { return v.Rule + ": " + v.Detail }

func violated(rule, format string, args ...any) error {
	return &Violation{Rule: rule, Detail: fmt.Sprintf(format, args...)}
}

type committed struct {
	entry raft.Entry
	term  raft.Term // The term in which a node first saw it as committed.
}

type written struct {
	term     raft.Term
	prevTerm raft.Term
	data     []byte
}

// checker watches the whole cluster from outside. No node can see it. It remembers what
// was ever true, so a rule that a crash hides later is still checked.
type checker struct {
	leaders   map[raft.Term]raft.NodeID
	entries   [][]written // entries[index]: every entry ever seen there, one per term.
	committed []committed // committed[i] is the entry at index i+1.
	applied   []raft.Entry
}

func newChecker() *checker { return &checker{leaders: map[raft.Term]raft.NodeID{}} }

// afterStep checks the node that just did something. Other nodes have not changed.
func (c *checker) afterStep(n *raft.Node, all []*replica.Replica) error {
	if err := c.electionSafety(n); err != nil {
		return err
	}
	if err := c.logMatching(n); err != nil {
		return err
	}
	known := len(c.committed)
	c.recordCommits(n)
	if n.Role() == raft.Leader {
		if err := c.leaderCompleteness(n, 0); err != nil {
			return err
		}
	}
	if len(c.committed) > known { // A new commit must be in every later leader's log.
		for _, r := range all {
			if r != nil && r.Node.Role() == raft.Leader {
				if err := c.leaderCompleteness(r.Node, known); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// electionSafety: at most one leader per term.
func (c *checker) electionSafety(n *raft.Node) error {
	if n.Role() != raft.Leader {
		return nil
	}
	if first, ok := c.leaders[n.Term()]; ok && first != n.ID() {
		return violated("election safety", "nodes %d and %d both lead term %d", first, n.ID(), n.Term())
	}
	c.leaders[n.Term()] = n.ID()
	return nil
}

// logMatching: two logs that hold an entry with the same index and term are equal up to
// there. It is enough that each (index, term) always has the same data and the same term
// before it. Equality of the whole prefix then follows by induction.
func (c *checker) logMatching(n *raft.Node) error {
	prev := raft.Term(0)
	for i, e := range n.Log() {
		if i == len(c.entries) {
			c.entries = append(c.entries, nil)
		}
		seen := false
		for _, w := range c.entries[i] {
			if w.term != e.Term {
				continue
			}
			seen = true
			if w.prevTerm != prev || !bytes.Equal(w.data, e.Data) {
				return violated("log matching", "node %d has a different entry %d of term %d", n.ID(), e.Index, e.Term)
			}
		}
		if !seen {
			c.entries[i] = append(c.entries[i], written{e.Term, prev, e.Data})
		}
		prev = e.Term
	}
	return nil
}

func (c *checker) recordCommits(n *raft.Node) {
	for i := len(c.committed); i < int(n.CommitIndex()); i++ {
		c.committed = append(c.committed, committed{n.Log()[i], n.Term()})
	}
}

// leaderCompleteness: an entry committed in one term is in the log of every later leader.
func (c *checker) leaderCompleteness(leader *raft.Node, from int) error {
	log := leader.Log()
	for i := from; i < len(c.committed); i++ {
		want := c.committed[i]
		if want.term >= leader.Term() {
			continue
		}
		if i >= len(log) || log[i].Term != want.entry.Term {
			return violated("leader completeness", "leader %d of term %d lacks entry %d, committed in term %d",
				leader.ID(), leader.Term(), i+1, want.term)
		}
	}
	return nil
}

// apply checks state machine safety: every node applies the same entry at each index.
func (c *checker) apply(node raft.NodeID, e raft.Entry) error {
	i := int(e.Index) - 1
	if i > len(c.applied) {
		return violated("state machine safety", "node %d applied entry %d before entry %d", node, e.Index, len(c.applied)+1)
	}
	if i == len(c.applied) {
		c.applied = append(c.applied, e)
		return nil
	}
	if first := c.applied[i]; first.Term != e.Term || !bytes.Equal(first.Data, e.Data) {
		return violated("state machine safety", "node %d applied (index %d, term %d), another node applied term %d there",
			node, e.Index, e.Term, first.Term)
	}
	return nil
}
