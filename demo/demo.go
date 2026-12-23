// Package demo serves the page, recorded simulations and one real cluster to play with.
package demo

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/sankrantisrikar/raft-kv/api"
	"github.com/sankrantisrikar/raft-kv/client"
	"github.com/sankrantisrikar/raft-kv/cluster"
	"github.com/sankrantisrikar/raft-kv/raft"
	"github.com/sankrantisrikar/raft-kv/results"
	"github.com/sankrantisrikar/raft-kv/sim"
	"github.com/sankrantisrikar/raft-kv/timeline"
	"github.com/sankrantisrikar/raft-kv/web"
)

const (
	clusterSize = 3
	sampleTime  = 50 * time.Millisecond
	maxFrames   = 5000 // Then the oldest half of the recording is dropped.
)

// Demo is the state behind the page.
type Demo struct {
	mu      sync.Mutex // Guards everything below.
	cluster *cluster.Cluster
	user    *client.Client
	line    timeline.Timeline
	start   time.Time
	leader  raft.NodeID
	writes  int
	action  sync.Mutex // One button at a time.
}

// New starts a real cluster of three processes and begins to record it.
func New(binary, dir string) (*Demo, error) {
	c, err := cluster.Start(binary, dir, clusterSize, false)
	if err != nil {
		return nil, err
	}
	d := &Demo{
		cluster: c, user: client.New(c.Clients), start: time.Now(),
		line: timeline.Timeline{
			Source: "cluster", Nodes: clusterSize, Messages: []timeline.Message{},
			Splits: []timeline.Split{}, Events: []timeline.Event{},
		},
	}
	go func() {
		for range time.Tick(sampleTime) {
			d.sample()
		}
	}()
	return d, nil
}

// Close kills the cluster.
func (d *Demo) Close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cluster.Stop()
}

func (d *Demo) now() float64 { return float64(time.Since(d.start).Microseconds()) / 1000 }

// sample asks every node how it is and stores what changed.
func (d *Demo) sample() {
	d.mu.Lock()
	defer d.mu.Unlock()
	t := d.now()
	for i, n := range d.cluster.Status() {
		f := timeline.Frame{Time: t, Node: raft.NodeID(i + 1)}
		if n != nil {
			f.Up, f.Role, f.Term, f.Commit, f.Log = true, n.Role, n.Term, n.Commit, n.Tail
			if n.Role == raft.Leader.String() && n.ID != d.leader {
				d.leader = n.ID
				d.say("leader", n.ID, "Node %d becomes leader of term %d", n.ID, n.Term)
			}
		}
		d.line.AddFrame(f)
	}
	d.line.End = t
	if len(d.line.Frames) > maxFrames {
		d.line.Frames = append([]timeline.Frame{}, d.line.Frames[maxFrames/2:]...)
	}
}

func (d *Demo) say(kind string, node raft.NodeID, format string, args ...any) {
	d.line.Events = append(d.line.Events, timeline.Event{Time: d.now(), Kind: kind, Node: node, Text: fmt.Sprintf(format, args...)})
}

func (d *Demo) note(kind string, node raft.NodeID, format string, args ...any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.say(kind, node, format, args...)
}

func (d *Demo) write() error {
	d.writes++
	value := fmt.Sprint(d.writes)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	d.note("ask", 0, "The client writes counter %s", value)
	start := time.Now()
	r, err := d.user.Do(ctx, api.Request{Op: "put", Key: "counter", Value: value})
	if err != nil {
		d.note("wait", 0, "No answer for counter %s in 5 s. The outcome is unknown", value)
		return fmt.Errorf("no majority answered within 5 seconds. Restart a node and try again")
	}
	d.note("told", r.Leader, "Node %d confirms counter %s after %d ms", r.Leader, value, time.Since(start).Milliseconds())
	return nil
}

func (d *Demo) killLeader() (raft.NodeID, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, n := range d.cluster.Status() {
		if n != nil && n.Role == raft.Leader.String() {
			d.cluster.Kill(n.ID)
			d.leader = raft.None
			d.say("crash", n.ID, "Node %d is killed with SIGKILL", n.ID)
			return n.ID, nil
		}
	}
	return raft.None, fmt.Errorf("there is no leader to kill. Restart the stopped nodes first")
}

func (d *Demo) restartAll() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for id := raft.NodeID(1); id <= clusterSize; id++ {
		if !d.cluster.Running(id) {
			if err := d.cluster.Restart(id); err != nil {
				return err
			}
			d.say("restart", id, "Node %d restarts from its disk", id)
		}
	}
	return nil
}

// failover is the guided step: write, kill the leader, write again, bring the node back.
func (d *Demo) failover() error {
	if err := d.restartAll(); err != nil {
		return err
	}
	if err := d.write(); err != nil {
		return err
	}
	time.Sleep(500 * time.Millisecond)
	if _, err := d.killLeader(); err != nil {
		return err
	}
	if err := d.write(); err != nil {
		return err
	}
	time.Sleep(500 * time.Millisecond)
	if err := d.restartAll(); err != nil {
		return err
	}
	time.Sleep(700 * time.Millisecond)
	return nil
}

// Handler returns the page and its data.
func (d *Demo) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(web.Files))
	mux.Handle("GET /results/", http.StripPrefix("/results/", http.FileServerFS(results.Files)))
	mux.HandleFunc("GET /story.json", func(w http.ResponseWriter, r *http.Request) {
		line, err := sim.RecordStory(sim.StorySeed)
		reply(w, line, err)
	})
	mux.HandleFunc("GET /cluster.json", func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		defer d.mu.Unlock()
		reply(w, d.line, nil)
	})
	mux.HandleFunc("GET /api/sim", func(w http.ResponseWriter, r *http.Request) {
		seed, err := strconv.ParseUint(r.URL.Query().Get("seed"), 10, 64)
		if err != nil {
			reply(w, nil, fmt.Errorf("the seed must be a whole number from 0 up"))
			return
		}
		line, _, err := sim.RecordRandom(seed)
		reply(w, line, err)
	})
	for name, run := range map[string]func() error{
		"write": d.write, "restart": d.restartAll, "failover": d.failover,
		"kill": func() error { _, err := d.killLeader(); return err },
	} {
		mux.HandleFunc("POST /api/"+name, func(w http.ResponseWriter, r *http.Request) {
			d.action.Lock()
			defer d.action.Unlock()
			err := run()
			reply(w, map[string]bool{"ok": err == nil}, err)
		})
	}
	// Another web page in the same browser must not be able to press the buttons.
	return http.NewCrossOriginProtection().Handler(mux)
}

func reply(w http.ResponseWriter, value any, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		value = map[string]string{"error": err.Error()}
	}
	json.NewEncoder(w).Encode(value)
}
