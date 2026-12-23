// Package storage keeps Raft's persistent state in one append-only file.
//
// The file is a list of frames. A frame holds everything written since the last sync:
//
//	length of payload | checksum of payload | checksum of this header | payload
//
// There is exactly one frame per sync, so a crash can damage only the last frame.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/sankrantisrikar/raft-kv/raft"
)

// File is the little that the log needs from a file. The simulator has its own version.
type File interface {
	ReadAll() ([]byte, error)
	Write(p []byte) (int, error) // Always at the end of the file.
	Truncate(size int64) error
	Sync() error
}

// ErrCorrupt means that data which had been synced is damaged. The node must not start,
// because it may have promised something that it can no longer remember.
var ErrCorrupt = errors.New("storage: synced data is damaged")

const headerSize = 12

const (
	recordState   = 1
	recordEntries = 2
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// WAL is the write-ahead log.
type WAL struct {
	file    File
	pending []byte // Records that no sync has covered yet.
}

// Open reads the file back. It cuts off a torn last frame.
func Open(file File) (*WAL, raft.HardState, []raft.Entry, error) {
	var state raft.HardState
	var entries []raft.Entry
	fail := func(err error) (*WAL, raft.HardState, []raft.Entry, error) {
		return nil, raft.HardState{}, nil, err
	}
	contents, err := file.ReadAll()
	if err != nil {
		return fail(err)
	}
	rest := contents
	for len(rest) > 0 {
		payload, ok := parseFrame(rest)
		if !ok {
			break
		}
		if state, entries, err = replay(payload, state, entries); err != nil {
			return fail(err)
		}
		rest = rest[headerSize+len(payload):]
	}
	if len(rest) > 0 {
		if hasFrame(rest[1:]) {
			return fail(fmt.Errorf("%w: bad frame at byte %d", ErrCorrupt, len(contents)-len(rest)))
		}
		if err := file.Truncate(int64(len(contents) - len(rest))); err != nil {
			return fail(err)
		}
		if err := file.Sync(); err != nil {
			return fail(err)
		}
	}
	return &WAL{file: file}, state, entries, nil
}

// Append records a change. It is not durable until Sync returns without an error.
// Entries replace everything in the log from the first one's index on.
func (w *WAL) Append(state *raft.HardState, entries []raft.Entry) {
	if state != nil {
		w.pending = append(w.pending, recordState)
		w.pending = binary.AppendUvarint(w.pending, uint64(state.Term))
		w.pending = binary.AppendUvarint(w.pending, uint64(state.Vote))
	}
	if len(entries) > 0 {
		w.pending = append(w.pending, recordEntries)
		w.pending = binary.AppendUvarint(w.pending, uint64(len(entries)))
		w.pending = binary.AppendUvarint(w.pending, uint64(entries[0].Index))
		for _, e := range entries {
			w.pending = binary.AppendUvarint(w.pending, uint64(e.Term))
			w.pending = binary.AppendUvarint(w.pending, uint64(len(e.Data)))
			w.pending = append(w.pending, e.Data...)
		}
	}
}

// Sync writes one frame and waits until it is on the disk. After an error the state of
// the file is unknown, so the caller must stop the node and not try again.
func (w *WAL) Sync() error {
	if len(w.pending) == 0 {
		return nil
	}
	frame := make([]byte, headerSize, headerSize+len(w.pending))
	binary.LittleEndian.PutUint32(frame[0:], uint32(len(w.pending)))
	binary.LittleEndian.PutUint32(frame[4:], crc32.Checksum(w.pending, castagnoli))
	binary.LittleEndian.PutUint32(frame[8:], crc32.Checksum(frame[:8], castagnoli))
	frame = append(frame, w.pending...)
	if _, err := w.file.Write(frame); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	w.pending = w.pending[:0]
	return nil
}

func parseFrame(b []byte) (payload []byte, ok bool) {
	if len(b) < headerSize || crc32.Checksum(b[:8], castagnoli) != binary.LittleEndian.Uint32(b[8:]) {
		return nil, false
	}
	size := uint64(binary.LittleEndian.Uint32(b))
	if size > uint64(len(b)-headerSize) {
		return nil, false
	}
	payload = b[headerSize : headerSize+size]
	return payload, crc32.Checksum(payload, castagnoli) == binary.LittleEndian.Uint32(b[4:])
}

// hasFrame reports whether a good frame starts anywhere in b.
func hasFrame(b []byte) bool {
	for i := range b {
		if _, ok := parseFrame(b[i:]); ok {
			return true
		}
	}
	return false
}

func replay(b []byte, state raft.HardState, entries []raft.Entry) (raft.HardState, []raft.Entry, error) {
	bad := false
	number := func() uint64 {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			bad, b = true, nil
			return 0
		}
		b = b[n:]
		return v
	}
	for len(b) > 0 && !bad {
		kind := b[0]
		b = b[1:]
		switch kind {
		case recordState:
			state = raft.HardState{Term: raft.Term(number()), Vote: raft.NodeID(number())}
		case recordEntries:
			count, first := number(), number()
			if first == 0 || first > uint64(len(entries))+1 {
				return state, nil, fmt.Errorf("%w: gap before entry %d", ErrCorrupt, first)
			}
			entries = entries[:first-1]
			for i := uint64(0); i < count && !bad; i++ {
				e := raft.Entry{Index: raft.Index(first + i), Term: raft.Term(number())}
				size := number()
				if size > uint64(len(b)) {
					bad = true
					break
				}
				if size > 0 {
					e.Data = append([]byte(nil), b[:size]...)
				}
				b = b[size:]
				entries = append(entries, e)
			}
		default:
			bad = true
		}
	}
	if bad {
		return state, nil, fmt.Errorf("%w: unreadable record", ErrCorrupt)
	}
	return state, entries, nil
}
