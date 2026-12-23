package server

import (
	"bufio"
	"encoding/gob"
	"encoding/json"
	"net"
	"time"

	"github.com/sankrantisrikar/raft-kv/api"
	"github.com/sankrantisrikar/raft-kv/raft"
)

const (
	redialPause    = 20 * time.Millisecond
	networkTimeout = 2 * time.Second
	maxLine        = 1 << 20
)

// link sends messages to one peer. It never blocks the node: if the peer is slow or away,
// messages are dropped, and Raft sends what is still needed again.
type link struct {
	address string
	queue   chan raft.Message
	stop    chan struct{}
}

func newLink(address string, stop chan struct{}) *link {
	l := &link{address: address, queue: make(chan raft.Message, 4096), stop: stop}
	go l.run()
	return l
}

func (l *link) send(m raft.Message) {
	select {
	case l.queue <- m:
	default:
	}
}

func (l *link) run() {
	for {
		conn, err := net.DialTimeout("tcp", l.address, networkTimeout)
		if err == nil {
			l.pump(conn)
			conn.Close()
		}
		for len(l.queue) > 0 { // Old messages are of no use to a peer that was away.
			<-l.queue
		}
		select {
		case <-l.stop:
			return
		case <-time.After(redialPause):
		}
	}
}

// pump writes messages until the connection breaks. It flushes when the queue is empty.
func (l *link) pump(conn net.Conn) {
	w := bufio.NewWriterSize(conn, 64<<10)
	encoder := gob.NewEncoder(w)
	for {
		select {
		case <-l.stop:
			return
		case m := <-l.queue:
			conn.SetWriteDeadline(time.Now().Add(networkTimeout))
			if encoder.Encode(m) != nil {
				return
			}
			if len(l.queue) == 0 && w.Flush() != nil {
				return
			}
		}
	}
}

func (s *Server) servePeer(conn net.Conn) {
	defer s.closeWithServer(conn)()
	decoder := gob.NewDecoder(bufio.NewReaderSize(conn, 64<<10))
	for {
		m := new(raft.Message)
		if decoder.Decode(m) != nil {
			return
		}
		if m.To != s.cfg.ID || m.From < 1 || int(m.From) > len(s.cfg.Peers) || m.From == s.cfg.ID {
			return
		}
		if !s.put(input{message: m}) {
			return
		}
	}
}

// clientConn is one client connection. Answers go through a queue, so that a client that
// does not read cannot stop the node.
type clientConn struct {
	conn  net.Conn
	queue chan api.Response
}

func (c *clientConn) send(r api.Response) {
	select {
	case c.queue <- r:
	default:
		c.conn.Close() // It asked for more than it reads.
	}
}

func (s *Server) serveClient(conn net.Conn) {
	defer s.closeWithServer(conn)()
	c := &clientConn{conn: conn, queue: make(chan api.Response, 1024)}
	done := make(chan struct{})
	defer close(done)
	go c.pump(done)

	lines := bufio.NewScanner(conn)
	lines.Buffer(nil, maxLine)
	for lines.Scan() {
		q := new(api.Request)
		err := json.Unmarshal(lines.Bytes(), q)
		if err == nil {
			err = validate(q)
		}
		if err != nil {
			c.send(api.Response{ID: q.ID, Status: api.Invalid, Error: err.Error()})
			continue
		}
		if !s.put(input{request: q, from: c}) {
			return
		}
	}
}

func (c *clientConn) pump(done chan struct{}) {
	w := bufio.NewWriter(c.conn)
	encoder := json.NewEncoder(w)
	for {
		select {
		case <-done:
			return
		case r := <-c.queue:
			c.conn.SetWriteDeadline(time.Now().Add(networkTimeout))
			if encoder.Encode(r) != nil || (len(c.queue) == 0 && w.Flush() != nil) {
				c.conn.Close()
				return
			}
		}
	}
}

// put hands an input to the owner goroutine. It returns false if the node has stopped.
func (s *Server) put(in input) bool {
	select {
	case s.inbox <- in:
		return true
	case <-s.stop:
		return false
	}
}

// closeWithServer closes conn when the node stops or when the returned function is called.
func (s *Server) closeWithServer(conn net.Conn) func() {
	done := make(chan struct{})
	go func() {
		select {
		case <-s.stop:
		case <-done:
		}
		conn.Close()
	}()
	return func() { close(done) }
}
