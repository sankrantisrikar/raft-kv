package sim

import (
	"fmt"

	"github.com/anishathalye/porcupine"
	"github.com/sankrantisrikar/raft-kv/kv"
	"github.com/sankrantisrikar/raft-kv/raft"
	"github.com/sankrantisrikar/raft-kv/replica"
)

const (
	clientTimeout = 120 * ms
	maxAttempts   = 12
)

// client sends one operation at a time and retries it with the same number.
type client struct {
	id       uint64
	seq      uint64
	current  kv.Command
	called   int64
	attempts int // 0 means idle.
	target   raft.NodeID
	lastRead map[string]string // To choose a compare-and-set that may succeed.
}

func ticketFor(c *client) uint64 { return c.id<<32 | c.seq }

// startOperation picks the next operation, or none after the faults have stopped.
func (s *Sim) startOperation(c *client) {
	if s.now >= s.cfg.Duration {
		return
	}
	c.seq++
	key := string(rune('x' + s.rng.IntN(s.cfg.Keys)))
	value := fmt.Sprintf("%d.%d ", c.id, c.seq)
	cmd := kv.Command{Client: c.id, Seq: c.seq, Key: key, Value: value}
	switch roll := s.rng.IntN(100); {
	case roll < 45:
		cmd.Op, cmd.Value = kv.Get, ""
	case roll < 60:
		cmd.Op = kv.Put
	case roll < 85:
		cmd.Op = kv.Append
	default:
		cmd.Op, cmd.Expect = kv.CAS, c.lastRead[key]
	}
	s.begin(c, cmd)
}

func (s *Sim) begin(c *client, cmd kv.Command) {
	c.current, c.called, c.attempts = cmd, s.tick(), 0
	s.sendRequest(c)
}

func (s *Sim) sendRequest(c *client) {
	c.attempts++
	seq, attempt := c.seq, c.attempts
	target, request := c.target, &replica.Request{Ticket: ticketFor(c), Command: c.current}
	s.record(Event{Kind: "request", Node: target, Client: c.id, Text: describe(c.current)})
	s.transmit(func() { s.handle(target, replica.Input{Request: request}) })
	s.after(clientTimeout, func() {
		if c.seq == seq && c.attempts == attempt {
			c.target = s.randomNode()
			s.retry(c)
		}
	})
}

func (s *Sim) retry(c *client) {
	if c.attempts < maxAttempts || s.now >= s.cfg.Duration {
		s.sendRequest(c)
		return
	}
	s.stats.Unknown++
	if c.current.Op != kv.Get { // A read without an answer says nothing.
		s.history = append(s.history, porcupine.Operation{
			ClientId: int(c.id), Input: c.current, Call: c.called, Output: outcome{}, Return: unknownReturn,
		})
	}
	s.finish(c)
}

// receiveAnswer handles an answer. Answers to earlier operations are ignored.
func (s *Sim) receiveAnswer(ticket uint64, from raft.NodeID, r replica.Response) {
	c := s.clients[ticket>>32-1]
	if ticket != ticketFor(c) || c.attempts == 0 {
		return
	}
	if r.Status != replica.Done {
		c.target = r.Leader
		if r.Leader == raft.None || r.Leader == from {
			c.target = s.randomNode()
		}
		seq, attempt := c.seq, c.attempts
		s.after(10*ms, func() {
			if c.seq == seq && c.attempts == attempt {
				s.retry(c)
			}
		})
		return
	}
	s.stats.Answered++
	s.record(Event{Kind: "answer", Node: from, Client: c.id, Text: describe(c.current), Value: r.Result.Value, OK: r.Result.OK})
	if c.current.Op == kv.Get {
		c.lastRead[c.current.Key] = r.Result.Value
	}
	s.history = append(s.history, porcupine.Operation{
		ClientId: int(c.id), Input: c.current, Call: c.called,
		Output: outcome{Known: true, Result: r.Result}, Return: s.tick(),
	})
	s.finish(c)
}

func (s *Sim) finish(c *client) {
	c.attempts = 0
	if s.cfg.Script == nil {
		s.after(s.between(1*ms, 30*ms), func() { s.startOperation(c) })
	}
}

func describe(c kv.Command) string {
	switch c.Op {
	case kv.Get:
		return "get " + c.Key
	case kv.CAS:
		return fmt.Sprintf("cas %s %q -> %q", c.Key, c.Expect, c.Value)
	}
	return fmt.Sprintf("%s %s %q", c.Op, c.Key, c.Value)
}
