// Package client talks to a cluster. It finds the leader and retries safely.
package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"time"

	"github.com/sankrantisrikar/raft-kv/api"
)

// ErrNoAnswer means that the time ran out. A write may or may not have happened, or may
// still happen.
var ErrNoAnswer = errors.New("client: no answer in time, the outcome is unknown")

const (
	attemptTimeout = time.Second
	retryPause     = 5 * time.Millisecond
)

// Client does one operation at a time. Use one Client per goroutine.
type Client struct {
	addresses []string
	id        uint64
	seq       uint64
	target    int
	conn      net.Conn
	reader    *bufio.Reader
	Retries   int // Attempts that did not give an answer.
}

// New returns a client for the nodes at these addresses, listed in ID order.
func New(addresses []string) *Client {
	return &Client{addresses: addresses, id: rand.Uint64() | 1, target: rand.IntN(len(addresses))}
}

// Close closes the connection.
func (c *Client) Close() {
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}

// Do runs get, put, append or cas. Each retry carries the same number, so that a write is
// applied at most once.
func (c *Client) Do(ctx context.Context, q api.Request) (api.Response, error) {
	c.seq++
	q.ID, q.Client, q.Seq = c.seq, c.id, c.seq
	for {
		r, err := c.ask(ctx, q)
		if err == nil && r.Status == api.Done {
			return r, nil
		}
		if err == nil && r.Status == api.Invalid {
			return r, fmt.Errorf("client: %s", r.Error)
		}
		c.Retries++
		c.chooseNode(r, err)
		select {
		case <-ctx.Done():
			return api.Response{}, ErrNoAnswer
		case <-time.After(retryPause):
		}
	}
}

// chooseNode follows the hint if there is one, or else tries the next node.
func (c *Client) chooseNode(r api.Response, err error) {
	next := (c.target + 1) % len(c.addresses)
	if err == nil && r.Leader > 0 && int(r.Leader) <= len(c.addresses) {
		next = int(r.Leader) - 1
	}
	if next != c.target || err != nil {
		c.Close()
	}
	c.target = next
}

func (c *Client) ask(ctx context.Context, q api.Request) (api.Response, error) {
	deadline := time.Now().Add(attemptTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if c.conn == nil {
		conn, err := net.DialTimeout("tcp", c.addresses[c.target], time.Until(deadline))
		if err != nil {
			return api.Response{}, err
		}
		c.conn, c.reader = conn, bufio.NewReader(conn)
	}
	c.conn.SetDeadline(deadline)
	line, err := json.Marshal(q)
	if err != nil {
		return api.Response{}, err
	}
	if _, err := c.conn.Write(append(line, '\n')); err != nil {
		return api.Response{}, err
	}
	for {
		var r api.Response
		text, err := c.reader.ReadBytes('\n')
		if err != nil {
			return r, err
		}
		if err := json.Unmarshal(text, &r); err != nil {
			return r, err
		}
		if r.ID == q.ID {
			return r, nil
		}
	}
}

// Status asks one node about itself.
func Status(address string, timeout time.Duration) (*api.NodeStatus, error) {
	c := New([]string{address})
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	r, err := c.ask(ctx, api.Request{ID: 1, Op: "status"})
	return r.Node, err
}
