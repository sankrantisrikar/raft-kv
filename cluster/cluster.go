// Package cluster starts a real cluster on this machine: one process per node.
package cluster

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/sankrantisrikar/raft-kv/api"
	"github.com/sankrantisrikar/raft-kv/client"
	"github.com/sankrantisrikar/raft-kv/raft"
)

// Cluster is a set of node processes. It is not safe for concurrent use.
type Cluster struct {
	Clients []string // Client addresses in ID order.
	binary  string
	dir     string
	peers   []string
	noSync  bool
	nodes   []*exec.Cmd // Nil while a node is down.
}

// Start runs size processes of the raftkv binary with data in dir, and waits for a leader.
func Start(binary, dir string, size int, noSync bool) (*Cluster, error) {
	ports, err := freePorts(2 * size)
	if err != nil {
		return nil, err
	}
	c := &Cluster{
		Clients: ports[:size], peers: ports[size:], binary: binary, dir: dir, noSync: noSync,
		nodes: make([]*exec.Cmd, size),
	}
	for i := range size {
		if err := c.Restart(raft.NodeID(i + 1)); err != nil {
			c.Stop()
			return nil, err
		}
	}
	if _, err := c.WaitForLeader(10 * time.Second); err != nil {
		c.Stop()
		return nil, err
	}
	return c, nil
}

// Restart starts a node that is down.
func (c *Cluster) Restart(id raft.NodeID) error {
	args := []string{
		"serve", "-id", fmt.Sprint(id), "-dir", filepath.Join(c.dir, fmt.Sprint(id)),
		"-peers", strings.Join(c.peers, ","), "-clients", strings.Join(c.Clients, ","),
	}
	if c.noSync {
		args = append(args, "-unsafe-no-sync")
	}
	cmd := exec.Command(c.binary, args...)
	cmd.Stderr = os.Stderr
	// The node watches its standard input and stops when this process is gone.
	if _, err := cmd.StdinPipe(); err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	c.nodes[id-1] = cmd
	return nil
}

// Kill stops a node with SIGKILL. It gets no chance to clean up.
func (c *Cluster) Kill(id raft.NodeID) {
	if cmd := c.nodes[id-1]; cmd != nil {
		cmd.Process.Kill()
		cmd.Wait()
		c.nodes[id-1] = nil
	}
}

// Stop kills all nodes.
func (c *Cluster) Stop() {
	for i := range c.nodes {
		c.Kill(raft.NodeID(i + 1))
	}
}

// Running reports whether a node's process was started and not killed.
func (c *Cluster) Running(id raft.NodeID) bool { return c.nodes[id-1] != nil }

// Status asks every running node. The entry of a node that does not answer is nil.
func (c *Cluster) Status() []*api.NodeStatus {
	all := make([]*api.NodeStatus, len(c.nodes))
	for i := range c.nodes {
		if c.nodes[i] != nil {
			all[i], _ = client.Status(c.Clients[i], 300*time.Millisecond)
		}
	}
	return all
}

// WaitForLeader waits until a leader has committed an entry of its own term.
func (c *Cluster) WaitForLeader(limit time.Duration) (raft.NodeID, error) {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		for _, n := range c.Status() {
			if n == nil || n.Role != raft.Leader.String() || len(n.Tail) == 0 {
				continue
			}
			if last := n.Tail[len(n.Tail)-1]; last.Term == n.Term && n.Commit >= last.Index {
				return n.ID, nil
			}
		}
	}
	return raft.None, fmt.Errorf("cluster: no leader after %v", limit)
}

// freePorts asks the system for ports that nobody uses. Another program could take one
// before the node opens it; then the node fails to start and says so.
func freePorts(count int) ([]string, error) {
	var addresses []string
	for range count {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		defer l.Close()
		addresses = append(addresses, l.Addr().String())
	}
	return addresses, nil
}
