package storage

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/sankrantisrikar/raft-kv/raft"
)

type memory struct{ data []byte }

func (m *memory) ReadAll() ([]byte, error)    { return append([]byte(nil), m.data...), nil }
func (m *memory) Write(p []byte) (int, error) { m.data = append(m.data, p...); return len(p), nil }
func (m *memory) Truncate(size int64) error   { m.data = m.data[:size]; return nil }
func (m *memory) Sync() error                 { return nil }

func entry(index raft.Index, term raft.Term, data string) raft.Entry {
	e := raft.Entry{Index: index, Term: term}
	if data != "" {
		e.Data = []byte(data)
	}
	return e
}

func write(t *testing.T, w *WAL, state *raft.HardState, entries ...raft.Entry) {
	t.Helper()
	w.Append(state, entries)
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
}

func open(t *testing.T, f File) (*WAL, raft.HardState, []raft.Entry) {
	t.Helper()
	w, state, entries, err := Open(f)
	if err != nil {
		t.Fatal(err)
	}
	return w, state, entries
}

func TestReopenReturnsWhatWasSynced(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node", "raft.log")
	f, err := OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	w, _, _ := open(t, f)
	write(t, w, &raft.HardState{Term: 1, Vote: 2}, entry(1, 1, ""), entry(2, 1, "a"), entry(3, 1, "b"))
	write(t, w, &raft.HardState{Term: 2, Vote: 3}, entry(2, 2, "c")) // Replaces entries 2 and 3.
	w.Append(nil, []raft.Entry{entry(3, 2, "never synced")})
	f.Close()

	f, err = OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	_, state, entries := open(t, f)
	if state != (raft.HardState{Term: 2, Vote: 3}) {
		t.Errorf("state is %+v", state)
	}
	if want := []raft.Entry{entry(1, 1, ""), entry(2, 2, "c")}; !reflect.DeepEqual(entries, want) {
		t.Errorf("entries are %v, want %v", entries, want)
	}
}

// Cut the file at every byte of the last frame, and also damage each of those bytes. The
// first frame must always survive, and the log must be usable afterwards.
func TestTornLastFrameIsCutOff(t *testing.T) {
	full := &memory{}
	w, _, _ := open(t, full)
	write(t, w, &raft.HardState{Term: 1, Vote: 1}, entry(1, 1, "kept"))
	first := len(full.data)
	write(t, w, nil, entry(2, 1, "torn"))

	check := func(name string, at int, data []byte) {
		f := &memory{data: append([]byte(nil), data...)}
		w, state, entries, err := Open(f)
		if err != nil {
			t.Fatalf("%s at %d: %v", name, at, err)
		}
		if state.Term != 1 || len(entries) != 1 || len(f.data) != first {
			t.Fatalf("%s at %d: %d entries, %d bytes left", name, at, len(entries), len(f.data))
		}
		write(t, w, nil, entry(2, 1, "again"))
		if _, _, entries := open(t, f); len(entries) != 2 {
			t.Fatalf("%s at %d: the log is not usable after the repair", name, at)
		}
	}
	for at := first; at < len(full.data); at++ {
		check("cut", at, full.data[:at])
		damaged := append([]byte(nil), full.data...)
		damaged[at] ^= 0xff
		check("damage", at, damaged)
	}
}

func TestDamageBeforeTheLastFrameIsRefused(t *testing.T) {
	f := &memory{}
	w, _, _ := open(t, f)
	write(t, w, &raft.HardState{Term: 1, Vote: 1}, entry(1, 1, "synced"))
	first := len(f.data)
	write(t, w, nil, entry(2, 1, "also synced"))
	for at := range first {
		damaged := &memory{data: append([]byte(nil), f.data...)}
		damaged.data[at] ^= 0xff
		if _, _, _, err := Open(damaged); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("damage at byte %d: error is %v, want ErrCorrupt", at, err)
		}
	}
}
