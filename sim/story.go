package sim

import (
	"fmt"
	"strings"

	"github.com/sankrantisrikar/raft-kv/api"
	"github.com/sankrantisrikar/raft-kv/kv"
	"github.com/sankrantisrikar/raft-kv/raft"
	"github.com/sankrantisrikar/raft-kv/timeline"
)

// recorder turns the events of a run into a timeline for the page.
type recorder struct {
	line timeline.Timeline
	sent map[*raft.Message]int // Position in line.Messages.
	role map[raft.NodeID]raft.Role
	down map[raft.NodeID]bool
}

// RecordRandom runs a seed with random faults and returns what happened.
func RecordRandom(seed uint64) (timeline.Timeline, Stats, error) {
	return recordRun(RandomConfig(seed))
}

func recordRun(cfg Config) (timeline.Timeline, Stats, error) {
	r := &recorder{
		line: timeline.Timeline{
			Source: "simulation", Seed: cfg.Seed, Nodes: cfg.Nodes,
			Messages: []timeline.Message{}, Splits: []timeline.Split{}, Events: []timeline.Event{},
		},
		sent: map[*raft.Message]int{}, role: map[raft.NodeID]raft.Role{}, down: map[raft.NodeID]bool{},
	}
	cfg.Record = r.event
	stats, err := Run(cfg)
	r.endSplit(r.line.End)
	return r.line, stats, err
}

func (r *recorder) event(e Event) {
	t := float64(e.Time) / float64(ms)
	r.line.End = t
	say := func(kind, format string, args ...any) {
		r.line.Events = append(r.line.Events, timeline.Event{Time: t, Kind: kind, Node: e.Node, Text: fmt.Sprintf(format, args...)})
	}
	switch e.Kind {
	case "state":
		n := e.State.Node
		if r.down[e.Node] {
			say("restart", "Node %d restarts from its disk", e.Node)
		}
		r.down[e.Node] = false
		if n.Role() == raft.Leader && r.role[e.Node] != raft.Leader {
			say("leader", "Node %d becomes leader of term %d", e.Node, n.Term())
		}
		r.role[e.Node] = n.Role()
		f := timeline.Frame{Time: t, Node: e.Node, Up: true, Role: n.Role().String(), Term: n.Term(), Commit: n.CommitIndex()}
		for _, entry := range n.Log() {
			f.Log = append(f.Log, api.Entry{Index: entry.Index, Term: entry.Term, Text: api.Describe(entry)})
		}
		r.line.AddFrame(f)
	case "crash":
		say("crash", "Node %d crashes", e.Node)
		r.down[e.Node], r.role[e.Node] = true, raft.Follower
		r.line.AddFrame(timeline.Frame{Time: t, Node: e.Node})
	case "pause":
		say("pause", "Node %d freezes", e.Node)
	case "send":
		kind := e.Msg.Type.String()
		if e.Msg.Type == raft.Append && len(e.Msg.Entries) == 0 {
			kind = "heartbeat"
		}
		r.sent[e.Msg] = len(r.line.Messages)
		r.line.Messages = append(r.line.Messages, timeline.Message{Sent: t, From: e.Msg.From, To: e.Msg.To, Kind: kind})
	case "deliver":
		if m := &r.line.Messages[r.sent[e.Msg]]; m.Arrived == 0 {
			m.Arrived = t
		}
	case "partition":
		r.endSplit(t)
		split := timeline.Split{From: t, Blocked: e.Blocked}
		r.line.Splits = append(r.line.Splits, split)
		say("split", "Links are cut: %s", strings.TrimPrefix(e.Text, "blocked: "))
	case "heal":
		if r.endSplit(t) {
			say("heal", "All links work again")
		}
	case "request":
		say("ask", "Client %d asks node %d: %s", e.Client, e.Node, e.Text)
	case "answer":
		if strings.HasPrefix(e.Text, "get ") {
			say("told", "Client %d is told by node %d: %s is %q", e.Client, e.Node, strings.TrimPrefix(e.Text, "get "), e.Value)
		} else {
			say("told", "Client %d is told by node %d: %s is done", e.Client, e.Node, e.Text)
		}
	case "retry":
		say("wait", "Node %d cannot confirm: client %d must ask again (%s)", e.Node, e.Client, e.Text)
	}
}

func (r *recorder) endSplit(t float64) bool {
	n := len(r.line.Splits)
	if n == 0 || r.line.Splits[n-1].To != 0 {
		return false
	}
	r.line.Splits[n-1].To = t
	return true
}

// StorySeed was chosen because its elections are quick and easy to follow. Any seed runs
// the same script.
const StorySeed = 1

// RecordStory plays a fixed list of faults for the guided demo. Message delays and election
// timeouts still come from the seed, and the chapters name the nodes that really acted.
func RecordStory(seed uint64) (timeline.Timeline, error) {
	st := &story{}
	line, _, err := recordRun(Config{
		Seed: seed, Nodes: 5, Clients: 2, Keys: 1, Duration: 4000 * ms, MaxBatch: 64, Patience: 1050 * ms,
		Script: st.plan,
	})
	if err != nil {
		return line, err
	}
	line.Chapters = st.chapters(line)
	return line, nil
}

type story struct {
	first, second, third raft.NodeID // Leaders, in order.
	companion            raft.NodeID // The node cut off together with the first leader.
	term1, term2, term3  raft.Term
}

const (
	storyWrite   = 500 * ms
	storySplit   = 900 * ms
	storyLost    = 1000 * ms
	storySecond  = 1700 * ms
	storyHeal    = 2000 * ms
	storyCrash   = 2600 * ms
	storyRestart = 3300 * ms
	storyRead    = 3700 * ms
)

func (st *story) plan(s *Sim) {
	ask := func(client int, target raft.NodeID, op kv.Op, key, value string) {
		c := s.clients[client-1]
		c.seq++
		c.target = target
		s.begin(c, kv.Command{Client: c.id, Seq: c.seq, Op: op, Key: key, Value: value})
	}
	s.after(storyWrite, func() {
		st.first, st.term1 = s.leaderID()
		ask(1, st.first, kv.Put, "color", "red")
	})
	s.after(storySplit, func() {
		st.companion = st.first%raft.NodeID(s.cfg.Nodes) + 1
		inside := func(id raft.NodeID) bool { return id == st.first || id == st.companion }
		s.partition(func(a, b raft.NodeID) bool { return inside(a) != inside(b) })
	})
	s.after(storyLost, func() { ask(1, st.first, kv.Put, "color", "blue") })
	s.after(storySecond, func() {
		st.second, st.term2 = s.leaderID()
		ask(2, st.second, kv.Put, "color", "green")
	})
	s.after(storyHeal, s.heal)
	s.after(storyCrash, func() {
		n := s.leaderNode()
		if n == nil {
			return
		}
		s.crashAtSync(n)
		ask(2, n.id, kv.Put, "size", "10")
		s.after(storyRestart-storyCrash, func() {
			if n.replica == nil {
				s.restart(n)
			}
		})
	})
	s.after(storyRead, func() {
		st.third, st.term3 = s.leaderID()
		ask(1, st.third, kv.Get, "color", "")
	})
}

func (s *Sim) leaderID() (raft.NodeID, raft.Term) {
	n := s.leaderNode()
	if n == nil {
		return raft.None, 0
	}
	return n.id, n.replica.Node.Term()
}

// crashAtSync kills the node after its next write to the file and before the sync.
func (s *Sim) crashAtSync(n *node) {
	usual := n.disk.step
	calls := 0
	n.disk.step = func() bool {
		if calls++; calls == 2 {
			n.disk.step = usual
			n.dying = true
		}
		return n.dying
	}
}

func (st *story) chapters(line timeline.Timeline) []timeline.Chapter {
	at := func(t int64) float64 { return float64(t) / float64(ms) }
	secondElection := at(storySecond)
	leaders := 0
	for _, e := range line.Events {
		if e.Kind == "leader" {
			if leaders++; leaders == 2 {
				secondElection = e.Time - 15
			}
		}
	}
	starts := []float64{0, at(storyWrite) - 10, at(storySplit) - 10, secondElection, at(storyHeal) - 10, at(storyCrash) - 10, line.End}
	texts := [][2]string{
		{"Five nodes elect a leader",
			fmt.Sprintf("No node is special at the start. Node %d is the first to run out of patience and asks for votes. A majority agrees, so it leads term %d. Its first log entry only marks the new term.", st.first, st.term1)},
		{"A write is copied before it is confirmed",
			fmt.Sprintf("A client asks node %d to set color to red. It is told \"done\" only after a majority has the entry on disk. A solid cell is committed. A dashed cell is not.", st.first)},
		{"The network splits, and a write gets no answer",
			fmt.Sprintf("Nodes %d and %d are cut off. Node %d still believes that it leads and accepts \"color blue\". But two nodes of five are no majority, so the entry stays dashed and the client hears nothing.", st.first, st.companion, st.first)},
		{"The majority carries on",
			fmt.Sprintf("The other three nodes elect node %d for term %d, and it confirms \"color green\". For a while two nodes think they lead, but only one of them can commit.", st.second, st.term2)},
		{"The split heals and the logs agree again",
			fmt.Sprintf("Node %d sees the higher term and steps down. Its unconfirmed entry is replaced, and its client is told to ask again. The repeated \"color blue\" keeps its number, so it counts once, after green.", st.first)},
		{"A leader dies between write and sync",
			fmt.Sprintf("Node %d gets \"size 10\" and crashes before the disk has it. It had told nobody, so nothing was promised. Node %d leads term %d, and the client's retry succeeds. The crashed node restarts and catches up.", st.second, st.third, st.term3)},
	}
	var chapters []timeline.Chapter
	for i, text := range texts {
		chapters = append(chapters, timeline.Chapter{From: starts[i], To: starts[i+1], Title: text[0], Text: text[1]})
	}
	return chapters
}
