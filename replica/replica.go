// Package replica joins the consensus core, the log on disk and the key-value store.
//
// Its one job is the order of work: persist, sync, send, apply, answer. The simulator and
// the real server both run this code.
package replica

import (
	"fmt"

	"github.com/sankrantisrikar/raft-kv/kv"
	"github.com/sankrantisrikar/raft-kv/raft"
	"github.com/sankrantisrikar/raft-kv/storage"
)

// Status says what happened to a request.
type Status uint8

const (
	// Done means that Result is the answer.
	Done Status = iota + 1
	// NotLeader means that nothing was done. Leader may name a better node to ask.
	NotLeader
	// Retry means that this node stopped being the leader. A write may still take effect,
	// so the client must send the same Seq again and not a new one.
	Retry
)

// Response answers one request.
type Response struct {
	Status Status
	Result kv.Result
	Leader raft.NodeID
}

// Request is a client command. Ticket is the caller's own name for it.
type Request struct {
	Ticket  uint64
	Command kv.Command
}

// Input is one thing to handle: a request, a message or (if both are nil) a tick.
type Input struct {
	Request *Request
	Message *raft.Message
}

// Outside is where messages and answers go.
type Outside interface {
	Send(m raft.Message)
	Answer(ticket uint64, r Response)
}

type waitingWrite struct {
	index  raft.Index
	term   raft.Term
	ticket uint64
}

type waitingRead struct {
	id     uint64
	ticket uint64
	key    string
}

// Replica is one running node.
type Replica struct {
	Node    *raft.Node
	Store   *kv.Store
	Applied raft.Index

	// OnApply, if set, sees each entry as it is applied. The simulator checks them.
	OnApply func(raft.Entry)

	wal     *storage.WAL
	outside Outside
	writes  []waitingWrite // In index order.
	reads   []waitingRead  // In arrival order.
	refused []uint64       // Tickets to answer with NotLeader.
	readID  uint64
}

// Open recovers a node from its file. The store starts empty and is rebuilt as the log is
// committed again: there are no snapshots.
func Open(cfg raft.Config, file storage.File, outside Outside) (*Replica, error) {
	wal, state, entries, err := storage.Open(file)
	if err != nil {
		return nil, err
	}
	return &Replica{
		Node:    raft.New(cfg, state, entries),
		Store:   kv.NewStore(),
		wal:     wal,
		outside: outside,
	}, nil
}

// Handle works through a batch of inputs with a single sync. An error means that the disk
// failed. The node must then stop: nothing from this batch has been sent.
func (r *Replica) Handle(batch []Input) error {
	outputs := r.step(batch)

	for _, out := range outputs {
		r.wal.Append(out.State, out.Entries)
	}
	if err := r.wal.Sync(); err != nil {
		return fmt.Errorf("node %d cannot persist: %w", r.Node.ID(), err)
	}
	for _, out := range outputs {
		for _, m := range out.Messages {
			r.outside.Send(m)
		}
	}
	for _, ticket := range r.refused {
		r.outside.Answer(ticket, Response{Status: NotLeader, Leader: r.Node.Leader()})
	}
	r.refused = nil
	for _, out := range outputs {
		if err := r.apply(out.Committed); err != nil {
			return err
		}
		r.answerReads(out)
	}
	if r.Node.Role() != raft.Leader {
		r.dropWrites()
	}
	return nil
}

// step runs the core on every input. Writes that arrive together are proposed together.
func (r *Replica) step(batch []Input) []raft.Output {
	var outputs []raft.Output
	var writes []*Request
	for _, in := range batch {
		switch {
		case in.Message != nil:
			outputs = append(outputs, r.Node.Receive(*in.Message))
		case in.Request == nil:
			outputs = append(outputs, r.Node.Tick())
		case in.Request.Command.Op != kv.Get:
			writes = append(writes, in.Request)
		default:
			outputs = append(outputs, r.startRead(in.Request))
		}
	}
	if len(writes) > 0 {
		outputs = append(outputs, r.startWrites(writes))
	}
	return outputs
}

func (r *Replica) startWrites(requests []*Request) raft.Output {
	commands := make([][]byte, len(requests))
	for i, q := range requests {
		commands[i] = q.Command.Encode()
	}
	out := r.Node.Propose(commands)
	first := r.Node.LastIndex() - raft.Index(len(requests)) + 1
	for i, q := range requests {
		if out.NotLeader {
			r.refused = append(r.refused, q.Ticket)
			continue
		}
		r.writes = append(r.writes, waitingWrite{first + raft.Index(i), r.Node.Term(), q.Ticket})
	}
	return out
}

func (r *Replica) startRead(q *Request) raft.Output {
	r.readID++
	out := r.Node.Read(r.readID)
	if out.NotLeader {
		r.refused = append(r.refused, q.Ticket)
		return out
	}
	r.reads = append(r.reads, waitingRead{r.readID, q.Ticket, q.Command.Key})
	return out
}

func (r *Replica) apply(entries []raft.Entry) error {
	for _, e := range entries {
		var result kv.Result
		if len(e.Data) > 0 { // Empty entries only mark the start of a term.
			command, err := kv.Decode(e.Data)
			if err != nil {
				return fmt.Errorf("entry %d: %w", e.Index, err)
			}
			result = r.Store.Apply(command)
		}
		r.Applied = e.Index
		if r.OnApply != nil {
			r.OnApply(e)
		}
		if len(r.writes) > 0 && r.writes[0].index == e.Index {
			w := r.writes[0]
			r.writes = r.writes[1:]
			if w.term == e.Term {
				r.outside.Answer(w.ticket, Response{Status: Done, Result: result, Leader: r.Node.Leader()})
			} else { // Another leader's entry took this place.
				r.outside.Answer(w.ticket, Response{Status: Retry, Leader: r.Node.Leader()})
			}
		}
	}
	return nil
}

func (r *Replica) answerReads(out raft.Output) {
	for _, id := range out.Reads {
		w := r.takeRead(id)
		r.outside.Answer(w.ticket, Response{Status: Done, Result: r.Store.Get(w.key), Leader: r.Node.Leader()})
	}
	for _, id := range out.FailedReads {
		r.outside.Answer(r.takeRead(id).ticket, Response{Status: Retry, Leader: r.Node.Leader()})
	}
}

// takeRead removes a read. The core releases and fails reads in arrival order.
func (r *Replica) takeRead(id uint64) waitingRead {
	w := r.reads[0]
	if w.id != id {
		panic(fmt.Sprintf("replica: read %d released before read %d", id, w.id))
	}
	r.reads = r.reads[1:]
	return w
}

// dropWrites tells clients that the outcome of their writes is no longer known here.
func (r *Replica) dropWrites() {
	for _, w := range r.writes {
		r.outside.Answer(w.ticket, Response{Status: Retry, Leader: r.Node.Leader()})
	}
	r.writes = nil
}
