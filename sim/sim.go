// Package sim runs a whole cluster in one goroutine on a virtual clock and breaks it.
//
// One seed decides everything: message delays, faults, client operations and election
// timeouts. So a failure can be repeated from its seed alone.
package sim

import (
	"container/heap"
	"fmt"
	"maps"
	"math/rand/v2"

	"github.com/sankrantisrikar/raft-kv/lincheck"
	"github.com/sankrantisrikar/raft-kv/raft"
	"github.com/sankrantisrikar/raft-kv/replica"
)

// Virtual time is counted in microseconds.
const (
	us = int64(1)
	ms = 1000 * us
)

const recoveryLimit = 20_000 * ms

// Config describes one run.
type Config struct {
	Seed     uint64
	Nodes    int
	Clients  int
	Keys     int
	Duration int64 // Faults and new operations stop here. Then everything must recover.

	Drop      float64 // Chance to lose a message.
	Duplicate float64
	Slow      float64 // Chance of a long delay, which reorders messages.
	FaultGap  int64   // Average time between crashes and partitions.
	MaxBatch  int     // Entries per append message.
	Patience  int64   // How long a client waits for an answer before it asks another node.

	Script func(*Sim)  // If set, it replaces the random faults and operations.
	Record func(Event) // If set, it receives every event.
}

// RandomConfig derives the shape of the run from the seed too, so that seeds differ in
// more than timing.
func RandomConfig(seed uint64) Config {
	rng := rand.New(rand.NewPCG(seed, 1))
	pick := func(values ...float64) float64 { return values[rng.IntN(len(values))] }
	return Config{
		Seed:      seed,
		Nodes:     3 + 2*rng.IntN(2),
		Clients:   2 + rng.IntN(4),
		Keys:      1 + rng.IntN(3),
		Duration:  int64(2000+rng.IntN(3000)) * ms,
		Drop:      pick(0, 0.02, 0.1, 0.25),
		Duplicate: pick(0, 0.05, 0.2),
		Slow:      pick(0, 0.05, 0.2),
		FaultGap:  int64(pick(80, 200, 500)) * ms,
		MaxBatch:  int(pick(1, 3, 64)),
		Patience:  int64(pick(120, 400, 1500)) * ms,
	}
}

// Stats counts what happened in a run.
type Stats struct {
	Steps        int `json:"steps"`
	Messages     int `json:"messages"`
	Dropped      int `json:"dropped"`
	Duplicated   int `json:"duplicated"`
	Crashes      int `json:"crashes"`
	CrashesMidIO int `json:"crashes_mid_io"`
	Partitions   int `json:"partitions"`
	Pauses       int `json:"pauses"`
	Leaders      int `json:"leaders"`
	Committed    int `json:"committed"`
	Overwritten  int `json:"overwritten"`
	Answered     int `json:"answered"`
	Unknown      int `json:"unknown"`
	Undecided    int `json:"undecided"`
}

// Event is one line of a trace.
type Event struct {
	Time   int64
	Kind   string
	Node   raft.NodeID
	Client uint64
	Msg    *raft.Message
	Text   string
	Value  string
	OK     bool

	Blocked [][2]raft.NodeID // For a partition.
	State   *replica.Replica // For a state event. Not part of the text.
}

func (e Event) String() string {
	line := fmt.Sprintf("%10d %-9s node=%d", e.Time, e.Kind, e.Node)
	if e.Client != 0 {
		line += fmt.Sprintf(" client=%d", e.Client)
	}
	if m := e.Msg; m != nil {
		line += fmt.Sprintf(" %s %d->%d term=%d at=%d/%d entries=%d commit=%d round=%d ok=%t match=%d hint=%d",
			m.Type, m.From, m.To, m.Term, m.LogIndex, m.LogTerm, len(m.Entries), m.Commit, m.Round, m.OK, m.Match, m.Hint)
	}
	if e.Text != "" {
		line += " " + e.Text
	}
	if e.Kind == "answer" {
		line += fmt.Sprintf(" = %q %t", e.Value, e.OK)
	}
	return line
}

type node struct {
	id      raft.NodeID
	disk    *disk
	replica *replica.Replica // Nil while the node is down.
	inbox   []replica.Input
	crashIn int // Dies at this many disk or send steps from now. 0 means not planned.
	dying   bool
	paused  int64 // The process does nothing until this time. Its inbox fills up.
}

// Sim is one running simulation.
type Sim struct {
	cfg     Config
	rng     *rand.Rand
	now     int64
	stamp   int64 // Strictly increasing, for the order of client calls and returns.
	order   int64
	events  eventQueue
	nodes   []*node
	blocked map[[2]raft.NodeID]bool
	clients []*client
	checker *checker
	history lincheck.History
	stats   Stats
	healed  bool
	failure error
}

// Run plays one simulation to the end. The error is a *Violation if a rule was broken.
func Run(cfg Config) (Stats, error) {
	s := &Sim{
		cfg:     cfg,
		rng:     rand.New(rand.NewPCG(cfg.Seed, 2)),
		blocked: map[[2]raft.NodeID]bool{},
		checker: newChecker(),
	}
	s.start()
	s.loop()
	if s.failure == nil {
		s.failure = s.finalChecks()
	}
	s.stats.Leaders = len(s.checker.leaders)
	s.stats.Committed = len(s.checker.committed)
	for i, versions := range s.checker.entries {
		if i < len(s.checker.committed) {
			s.stats.Overwritten += len(versions) - 1
		}
	}
	return s.stats, s.failure
}

func (s *Sim) start() {
	for i := range s.cfg.Nodes {
		n := &node{id: raft.NodeID(i + 1)}
		n.disk = &disk{step: func() bool { return s.dies(n) }}
		s.nodes = append(s.nodes, n)
		s.restart(n)
		period := s.between(9*ms, 11*ms) // Clocks run at different speeds.
		s.after(s.between(0, period), func() { s.tickForever(n, period) })
	}
	for i := range s.cfg.Clients {
		c := &client{id: uint64(i + 1), target: s.randomNode(), lastRead: map[string]string{}}
		s.clients = append(s.clients, c)
		if s.cfg.Script == nil {
			s.after(s.between(0, 50*ms), func() { s.startOperation(c) })
		}
	}
	if s.cfg.Script != nil {
		s.cfg.Script(s)
	} else {
		s.after(s.cfg.FaultGap, s.injectFaults)
	}
}

func (s *Sim) loop() {
	for s.failure == nil && !(s.healed && s.recovered()) {
		if !s.healed && s.now >= s.cfg.Duration {
			s.healEverything()
		}
		if s.now > s.cfg.Duration+recoveryLimit {
			s.failure = violated("recovery", "the cluster did not recover within %d s without faults", recoveryLimit/ms/1000)
			return
		}
		e := heap.Pop(&s.events).(event)
		s.now = e.time
		e.run()
	}
}

// recovered: all clients have answers, and all nodes have applied the whole log.
func (s *Sim) recovered() bool {
	for _, c := range s.clients {
		if c.attempts > 0 {
			return false
		}
	}
	applied := s.nodes[0].replica.Applied
	for _, n := range s.nodes {
		if n.replica.Applied != applied || n.replica.Node.LastIndex() != applied || n.replica.Node.Leader() == raft.None {
			return false
		}
	}
	return len(s.checker.committed) == int(applied)
}

func (s *Sim) finalChecks() error {
	want := s.nodes[0].replica.Store.Data()
	for _, n := range s.nodes[1:] {
		if !maps.Equal(want, n.replica.Store.Data()) {
			return violated("equal stores", "nodes 1 and %d hold different data after recovery", n.id)
		}
	}
	switch s.history.Check() {
	case lincheck.Undecided:
		s.stats.Undecided++
	case lincheck.Broken:
		return violated("linearizability", "no order of the %d client operations explains the answers", s.history.Len())
	}
	return nil
}

// handle puts an input into the node's inbox. Inputs that arrive close together are handled
// as one batch, as in the real server.
func (s *Sim) handle(id raft.NodeID, in replica.Input) {
	n := s.nodes[id-1]
	if n.replica == nil {
		return
	}
	n.inbox = append(n.inbox, in)
	if len(n.inbox) == 1 {
		current := n.replica
		s.after(max(s.between(0, 300*us), n.paused-s.now), func() {
			if n.replica == current {
				s.runBatch(n)
			}
		})
	}
}

func (s *Sim) runBatch(n *node) {
	batch := n.inbox
	n.inbox = nil
	s.stats.Steps++
	err := s.handleSafely(n, batch)
	switch {
	case n.dying:
		s.stats.CrashesMidIO++
		s.crash(n)
	case err != nil && s.failure == nil:
		s.failure = violated("assertion", "%v", err)
	case s.failure == nil:
		s.failure = s.checker.afterStep(n.replica.Node, s.replicas())
		s.recordState(n)
	}
}

// handleSafely turns a failed assertion in the code under test into a violation.
func (s *Sim) handleSafely(n *node, batch []replica.Input) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%v", p)
		}
	}()
	return n.replica.Handle(batch)
}

func (s *Sim) tickForever(n *node, period int64) {
	s.handle(n.id, replica.Input{})
	s.after(period, func() { s.tickForever(n, period) })
}

func (s *Sim) restart(n *node) {
	r, err := replica.Open(raft.Config{
		ID: n.id, Nodes: s.nodeIDs(), ElectionTicks: 15, HeartbeatTicks: 5, MaxBatch: s.cfg.MaxBatch, Rand: s.rng,
	}, n.disk, outside{s, n})
	if err != nil {
		s.failure = violated("restart", "node %d: %v", n.id, err)
		return
	}
	r.OnApply = func(e raft.Entry) {
		if err := s.checker.apply(n.id, e); err != nil && s.failure == nil {
			s.failure = err
		}
	}
	n.replica = r
	s.recordState(n)
}

func (s *Sim) crash(n *node) {
	n.disk.crash(s.rng)
	n.replica, n.inbox, n.crashIn, n.dying, n.paused = nil, nil, 0, false, 0
	s.stats.Crashes++
	s.record(Event{Kind: "crash", Node: n.id})
}

// dies is called at every disk operation and send.
func (s *Sim) dies(n *node) bool {
	if n.crashIn > 0 {
		n.crashIn--
		n.dying = n.crashIn == 0
	}
	return n.dying
}

// outside connects one node to the simulated network.
type outside struct {
	sim  *Sim
	node *node
}

func (o outside) Send(m raft.Message) {
	if o.node.dying || o.sim.dies(o.node) {
		return
	}
	s := o.sim
	s.record(Event{Kind: "send", Node: m.From, Msg: &m})
	if s.blocked[[2]raft.NodeID{m.From, m.To}] {
		s.stats.Dropped++
		return
	}
	s.transmit(func() {
		if s.blocked[[2]raft.NodeID{m.From, m.To}] {
			s.stats.Dropped++
			return
		}
		s.record(Event{Kind: "deliver", Node: m.To, Msg: &m})
		s.handle(m.To, replica.Input{Message: &m})
	})
}

func (o outside) Answer(ticket uint64, r replica.Response) {
	if o.node.dying || o.sim.dies(o.node) {
		return
	}
	o.sim.transmit(func() { o.sim.receiveAnswer(ticket, o.node.id, r) })
}

// transmit delivers something after a delay, twice, or not at all.
func (s *Sim) transmit(deliver func()) {
	s.stats.Messages++
	copies := 1
	if s.chance(s.cfg.Drop) {
		s.stats.Dropped++
		copies = 0
	} else if s.chance(s.cfg.Duplicate) {
		s.stats.Duplicated++
		copies = 2
	}
	for range copies {
		delay := s.between(200*us, 3*ms)
		if s.chance(s.cfg.Slow) {
			delay = s.between(3*ms, 400*ms)
		}
		s.after(delay, deliver)
	}
}

func (s *Sim) chance(p float64) bool { return p > 0 && !s.healed && s.rng.Float64() < p }

func (s *Sim) between(low, high int64) int64 { return low + s.rng.Int64N(high-low) }

func (s *Sim) randomNode() raft.NodeID { return raft.NodeID(1 + s.rng.IntN(s.cfg.Nodes)) }

func (s *Sim) tick() int64 {
	s.stamp++
	return s.stamp
}

func (s *Sim) nodeIDs() []raft.NodeID {
	ids := make([]raft.NodeID, s.cfg.Nodes)
	for i := range ids {
		ids[i] = raft.NodeID(i + 1)
	}
	return ids
}

func (s *Sim) replicas() []*replica.Replica {
	all := make([]*replica.Replica, len(s.nodes))
	for i, n := range s.nodes {
		all[i] = n.replica
	}
	return all
}

func (s *Sim) record(e Event) {
	if s.cfg.Record != nil {
		e.Time = s.now
		s.cfg.Record(e)
	}
}

func (s *Sim) recordState(n *node) {
	if s.cfg.Record != nil {
		r := n.replica
		s.record(Event{Kind: "state", Node: n.id, State: r, Text: fmt.Sprintf("%s term=%d last=%d commit=%d applied=%d",
			r.Node.Role(), r.Node.Term(), r.Node.LastIndex(), r.Node.CommitIndex(), r.Applied)})
	}
}

// event is something that will happen at a time. order breaks ties in a fixed way.
type event struct {
	time  int64
	order int64
	run   func()
}

func (s *Sim) after(delay int64, run func()) {
	s.order++
	heap.Push(&s.events, event{s.now + delay, s.order, run})
}

type eventQueue []event

func (q eventQueue) Len() int      { return len(q) }
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q eventQueue) Less(i, j int) bool {
	if q[i].time != q[j].time {
		return q[i].time < q[j].time
	}
	return q[i].order < q[j].order
}
func (q *eventQueue) Push(x any) { *q = append(*q, x.(event)) }
func (q *eventQueue) Pop() any {
	old := *q
	last := old[len(old)-1]
	old[len(old)-1] = event{}
	*q = old[:len(old)-1]
	return last
}
