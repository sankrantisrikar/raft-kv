package sim

import (
	"errors"
	"math/rand/v2"
)

var errCrashed = errors.New("sim: the process is dead")

// disk is a file that forgets. Bytes after synced may be lost, cut or damaged by a crash.
type disk struct {
	data   []byte
	synced int
	step   func() bool // Called at each point where the process may die. True means it died.
}

func (d *disk) ReadAll() ([]byte, error) { return append([]byte(nil), d.data...), nil }

func (d *disk) Write(p []byte) (int, error) {
	if d.step() {
		return 0, errCrashed
	}
	d.data = append(d.data, p...)
	return len(p), nil
}

func (d *disk) Truncate(size int64) error {
	d.data = d.data[:size]
	d.synced = min(d.synced, len(d.data))
	return nil
}

func (d *disk) Sync() error {
	if d.step() { // Written, not synced.
		return errCrashed
	}
	d.synced = len(d.data)
	if d.step() { // Synced, nothing sent yet.
		return errCrashed
	}
	return nil
}

// crash keeps the synced bytes and a random part of the rest, which may be damaged.
func (d *disk) crash(rng *rand.Rand) {
	loose := d.data[d.synced:]
	kept := loose[:rng.IntN(len(loose)+1)]
	if len(kept) > 0 && rng.IntN(2) == 0 {
		kept[rng.IntN(len(kept))] ^= byte(1 + rng.IntN(255))
	}
	d.data = append(append([]byte(nil), d.data[:d.synced]...), kept...)
	d.synced = len(d.data) // What survived the crash is what the disk really holds.
}
