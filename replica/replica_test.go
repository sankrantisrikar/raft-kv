package replica

import (
	"errors"
	"slices"
	"testing"

	"github.com/sankrantisrikar/raft-kv/kv"
	"github.com/sankrantisrikar/raft-kv/raft"
)

type always struct{}

func (always) IntN(int) int { return 0 }

// world records the order of everything the replica does to the outside.
type world struct {
	steps   []string
	answers map[uint64]Response
	fail    bool
}

func (w *world) ReadAll() ([]byte, error)    { return nil, nil }
func (w *world) Truncate(int64) error        { return nil }
func (w *world) Write(p []byte) (int, error) { w.steps = append(w.steps, "write"); return len(p), nil }
func (w *world) Sync() error {
	if w.fail {
		return errors.New("disk failure")
	}
	w.steps = append(w.steps, "sync")
	return nil
}
func (w *world) Send(raft.Message) { w.steps = append(w.steps, "send") }
func (w *world) Answer(ticket uint64, r Response) {
	w.steps = append(w.steps, "answer")
	w.answers[ticket] = r
}

func leader(t *testing.T) (*Replica, *world) {
	t.Helper()
	w := &world{answers: map[uint64]Response{}}
	r, err := Open(raft.Config{ID: 1, Nodes: []raft.NodeID{1, 2, 3}, ElectionTicks: 3, HeartbeatTicks: 1, MaxBatch: 9, Rand: always{}}, w, w)
	if err != nil {
		t.Fatal(err)
	}
	handle(t, r, Input{}, Input{}, Input{})
	handle(t, r, message(raft.Message{Type: raft.VoteReply, From: 2, Term: 1, OK: true}))
	if r.Node.Role() != raft.Leader {
		t.Fatal("no leader")
	}
	w.steps = nil
	return r, w
}

func handle(t *testing.T, r *Replica, batch ...Input) {
	t.Helper()
	if err := r.Handle(batch); err != nil {
		t.Fatal(err)
	}
}

func message(m raft.Message) Input { return Input{Message: &m} }

func put(ticket uint64, value string) Input {
	return Input{Request: &Request{Ticket: ticket, Command: kv.Command{Client: ticket, Seq: 1, Op: kv.Put, Key: "k", Value: value}}}
}

func TestOneSyncBeforeAnythingIsSent(t *testing.T) {
	r, w := leader(t)
	handle(t, r, put(1, "a"), put(2, "b"), put(3, "c"))
	if want := []string{"write", "sync", "send", "send"}; !slices.Equal(w.steps, want) {
		t.Fatalf("steps are %v, want %v", w.steps, want)
	}
	if len(w.answers) != 0 {
		t.Fatal("a write was answered before it was committed")
	}
	handle(t, r, message(raft.Message{Type: raft.AppendReply, From: 2, Term: 1, OK: true, Match: 4}))
	if len(w.answers) != 3 || w.answers[1].Status != Done || r.Store.Get("k").Value != "c" {
		t.Fatalf("after the commit: answers %+v, value %q", w.answers, r.Store.Get("k").Value)
	}
}

func TestDiskFailureStopsTheNodeSilently(t *testing.T) {
	r, w := leader(t)
	w.fail = true
	if err := r.Handle([]Input{put(1, "a")}); err == nil {
		t.Fatal("no error")
	}
	if slices.Contains(w.steps, "send") || len(w.answers) != 0 {
		t.Fatalf("something left the node after a failed sync: %v", w.steps)
	}
}

// One append from a new leader both replaces the waiting write and commits its replacement.
func TestReplacedWriteIsNotReportedAsDone(t *testing.T) {
	r, w := leader(t)
	handle(t, r, put(1, "lost"))
	other := kv.Command{Client: 9, Seq: 1, Op: kv.Put, Key: "k", Value: "other"}
	handle(t, r, message(raft.Message{
		Type: raft.Append, From: 3, Term: 2, LogIndex: 1, LogTerm: 1, Commit: 2,
		Entries: []raft.Entry{{Index: 2, Term: 2, Data: other.Encode()}},
	}))
	if got := w.answers[1]; got.Status != Retry {
		t.Fatalf("the client of the lost write was told %+v", got)
	}
}

func TestFollowerRefusesAndNamesTheLeader(t *testing.T) {
	r, w := leader(t)
	handle(t, r, message(raft.Message{Type: raft.Append, From: 3, Term: 2}))
	handle(t, r, put(1, "a"), Input{Request: &Request{Ticket: 2, Command: kv.Command{Op: kv.Get, Key: "k"}}})
	for ticket := uint64(1); ticket <= 2; ticket++ {
		if got := w.answers[ticket]; got.Status != NotLeader || got.Leader != 3 {
			t.Errorf("answer %d is %+v, want a pointer to node 3", ticket, got)
		}
	}
}
