// Package server runs one node on real TCP connections and a real file.
//
// One goroutine owns the replica. All others only move data between it and the network.
package server

import (
	"fmt"
	"math/rand/v2"
	"net"
	"path/filepath"
	"sync"
	"time"

	"github.com/sankrantisrikar/raft-kv/api"
	"github.com/sankrantisrikar/raft-kv/kv"
	"github.com/sankrantisrikar/raft-kv/raft"
	"github.com/sankrantisrikar/raft-kv/replica"
	"github.com/sankrantisrikar/raft-kv/storage"
)

const (
	tickTime       = 10 * time.Millisecond
	heartbeatTicks = 5  // 50 ms
	electionTicks  = 15 // 150 to 300 ms
	maxBatch       = 1024
	statusEntries  = 12
)

// Config describes one node. Peers and Clients list the addresses of all nodes, in ID order.
type Config struct {
	ID      raft.NodeID
	Peers   []string // Where nodes talk to each other.
	Clients []string // Where clients connect.
	Dir     string
	NoSync  bool // Benchmark only.
}

// input is one thing for the owner goroutine to do.
type input struct {
	message *raft.Message
	request *api.Request
	from    *clientConn // Set together with request.
}

type caller struct {
	conn *clientConn
	id   uint64
}

// Server is a running node.
type Server struct {
	cfg     Config
	replica *replica.Replica
	file    *storage.OSFile
	inbox   chan input
	links   map[raft.NodeID]*link

	callers    map[uint64]caller // Who waits for which ticket.
	lastTicket uint64

	listeners []net.Listener
	stop      chan struct{}
	once      sync.Once
}

// Run starts the node and returns when it fails or is closed.
func Run(cfg Config) error {
	s, err := open(cfg)
	if err != nil {
		return err
	}
	defer s.Close()
	return s.loop()
}

func open(cfg Config) (*Server, error) {
	file, err := storage.OpenFile(filepath.Join(cfg.Dir, "raft.log"))
	if err != nil {
		return nil, err
	}
	file.NoSync = cfg.NoSync
	s := &Server{
		cfg: cfg, file: file, inbox: make(chan input, 4*maxBatch),
		links: map[raft.NodeID]*link{}, callers: map[uint64]caller{}, stop: make(chan struct{}),
	}
	var ids []raft.NodeID
	for i := range cfg.Peers {
		ids = append(ids, raft.NodeID(i+1))
	}
	s.replica, err = replica.Open(raft.Config{
		ID: cfg.ID, Nodes: ids, ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
		MaxBatch: maxBatch, Rand: rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
	}, file, s)
	if err != nil {
		file.Close()
		return nil, err
	}
	if err := s.listen(cfg.Peers[cfg.ID-1], s.servePeer); err != nil {
		s.Close()
		return nil, err
	}
	if err := s.listen(cfg.Clients[cfg.ID-1], s.serveClient); err != nil {
		s.Close()
		return nil, err
	}
	for _, id := range ids {
		if id != cfg.ID {
			s.links[id] = newLink(cfg.Peers[id-1], s.stop)
		}
	}
	return s, nil
}

func (s *Server) listen(address string, serve func(net.Conn)) error {
	l, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	s.listeners = append(s.listeners, l)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go serve(conn)
		}
	}()
	return nil
}

// Close stops the node without any clean-up on disk, like a crash.
func (s *Server) Close() {
	s.once.Do(func() {
		close(s.stop)
		for _, l := range s.listeners {
			l.Close()
		}
		s.file.Close()
	})
}

// loop is the only goroutine that touches the replica. It takes everything that is waiting
// and handles it as one batch, so many writes share one sync.
func (s *Server) loop() error {
	ticker := time.NewTicker(tickTime)
	defer ticker.Stop()
	for {
		var batch []replica.Input
		select {
		case <-s.stop:
			return nil
		case <-ticker.C:
			batch = append(batch, replica.Input{})
		case in := <-s.inbox:
			batch = s.accept(batch, in)
		}
		for len(s.inbox) > 0 && len(batch) < maxBatch {
			batch = s.accept(batch, <-s.inbox)
		}
		if err := s.replica.Handle(batch); err != nil {
			return err
		}
	}
}

func (s *Server) accept(batch []replica.Input, in input) []replica.Input {
	if in.message != nil {
		return append(batch, replica.Input{Message: in.message})
	}
	if in.request.Op == "status" {
		in.from.send(api.Response{ID: in.request.ID, Status: api.Done, Node: s.status()})
		return batch
	}
	q := in.request
	s.lastTicket++
	s.callers[s.lastTicket] = caller{in.from, q.ID}
	return append(batch, replica.Input{Request: &replica.Request{
		Ticket: s.lastTicket,
		Command: kv.Command{
			Client: q.Client, Seq: q.Seq, Op: api.ParseOp(q.Op), Key: q.Key, Value: q.Value, Expect: q.Expect,
		},
	}})
}

// Send implements replica.Outside.
func (s *Server) Send(m raft.Message) { s.links[m.To].send(m) }

// Answer implements replica.Outside.
func (s *Server) Answer(ticket uint64, r replica.Response) {
	c := s.callers[ticket]
	delete(s.callers, ticket)
	status := map[replica.Status]string{replica.Done: api.Done, replica.NotLeader: api.NotLeader, replica.Retry: api.Retry}[r.Status]
	c.conn.send(api.Response{
		ID: c.id, Status: status, Value: r.Result.Value, OK: r.Result.OK, Stale: r.Result.Stale, Leader: r.Leader,
	})
}

func (s *Server) status() *api.NodeStatus {
	n := s.replica.Node
	st := &api.NodeStatus{
		ID: n.ID(), Role: n.Role().String(), Term: n.Term(), Leader: n.Leader(),
		Commit: n.CommitIndex(), Last: n.LastIndex(), Tail: []api.Entry{},
	}
	log := n.Log()
	for _, e := range log[max(0, len(log)-statusEntries):] {
		st.Tail = append(st.Tail, api.Entry{Index: e.Index, Term: e.Term, Text: api.Describe(e)})
	}
	return st
}

func validate(q *api.Request) error {
	if q.Op == "status" {
		return nil
	}
	op := api.ParseOp(q.Op)
	if op == 0 {
		return fmt.Errorf("unknown op %q", q.Op)
	}
	if op != kv.Get && (q.Client == 0 || q.Seq == 0) {
		return fmt.Errorf("a write needs a client and a seq number, so that a retry is not applied twice")
	}
	return nil
}
