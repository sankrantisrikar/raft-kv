// Package timeline is the format of the page's main view: what every node looked like at
// every moment. A simulated run and a real cluster both produce it.
package timeline

import (
	"slices"

	"github.com/sankrantisrikar/raft-kv/api"
	"github.com/sankrantisrikar/raft-kv/raft"
)

// Timeline is one recorded run. Times are in milliseconds from its start.
type Timeline struct {
	Source   string    `json:"source"` // "simulation" or "cluster"
	Seed     uint64    `json:"seed,omitempty"`
	Nodes    int       `json:"nodes"`
	End      float64   `json:"end"`
	Frames   []Frame   `json:"frames"`
	Messages []Message `json:"messages"`
	Splits   []Split   `json:"splits"`
	Events   []Event   `json:"events"`
	Chapters []Chapter `json:"chapters,omitempty"`
}

// Frame is the state of one node from a time on, until its next frame.
type Frame struct {
	Time   float64     `json:"t"`
	Node   raft.NodeID `json:"node"`
	Up     bool        `json:"up"`
	Role   string      `json:"role,omitempty"`
	Term   raft.Term   `json:"term,omitempty"`
	Commit raft.Index  `json:"commit"`
	Log    []api.Entry `json:"log"` // For a real cluster, only the newest entries.
}

// Message is one message between nodes. Arrived is 0 if it was lost.
type Message struct {
	Sent    float64     `json:"sent"`
	Arrived float64     `json:"arrived,omitempty"`
	From    raft.NodeID `json:"from"`
	To      raft.NodeID `json:"to"`
	Kind    string      `json:"kind"` // vote, voteReply, append, appendReply or heartbeat
}

// Split is a time during which some links were cut. Blocked holds [from, to] pairs.
type Split struct {
	From    float64          `json:"from"`
	To      float64          `json:"to"`
	Blocked [][2]raft.NodeID `json:"blocked"`
}

// Event is something worth a line of text.
type Event struct {
	Time float64     `json:"t"`
	Kind string      `json:"kind"` // leader, crash, restart, split, heal, pause, ask, told, wait
	Node raft.NodeID `json:"node,omitempty"`
	Text string      `json:"text"`
}

// Chapter is a part of the run that the guided demo explains.
type Chapter struct {
	From  float64 `json:"from"`
	To    float64 `json:"to"`
	Title string  `json:"title"`
	Text  string  `json:"text"`
}

// AddFrame stores a frame if the node looks different from its last frame.
func (t *Timeline) AddFrame(f Frame) {
	for _, last := range slices.Backward(t.Frames) {
		if last.Node != f.Node {
			continue
		}
		if last.Up == f.Up && last.Role == f.Role && last.Term == f.Term && last.Commit == f.Commit && slices.Equal(last.Log, f.Log) {
			return
		}
		break
	}
	t.Frames = append(t.Frames, f)
}
