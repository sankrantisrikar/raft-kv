// Package kv is the replicated state machine: a string map with four operations.
package kv

import (
	"encoding/binary"
	"errors"
)

// Op is an operation on one key.
type Op uint8

// Get is answered by the leader from memory. The others go through the log.
const (
	Get Op = iota + 1
	Put
	Append
	CAS // Set Value if the current value equals Expect.
)

func (o Op) String() string { return [...]string{"none", "get", "put", "append", "cas"}[o] }

// Command is one client operation. Client and Seq identify it across retries.
type Command struct {
	Client uint64
	Seq    uint64
	Op     Op
	Key    string
	Value  string
	Expect string
}

// Result is the answer to a command.
type Result struct {
	Value string // Get: the value, or "" if the key is not set.
	OK    bool   // CAS: whether the value was set. True for the other operations.
	Stale bool   // The client has already moved on to a later command, so this one was not applied.
}

type session struct {
	seq    uint64
	result Result
}

// Store holds the data and the last answer given to each client.
type Store struct {
	data     map[string]string
	sessions map[uint64]session
}

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{data: map[string]string{}, sessions: map[uint64]session{}}
}

// Apply runs a command from the log. A command that was already applied is not run again:
// the client gets the saved answer.
func (s *Store) Apply(c Command) Result {
	if last, ok := s.sessions[c.Client]; ok {
		if c.Seq == last.seq {
			return last.result
		}
		if c.Seq < last.seq {
			return Result{Stale: true}
		}
	}
	r := s.run(c)
	s.sessions[c.Client] = session{seq: c.Seq, result: r}
	return r
}

func (s *Store) run(c Command) Result {
	switch c.Op {
	case Put:
		s.data[c.Key] = c.Value
	case Append:
		s.data[c.Key] += c.Value
	case CAS:
		if s.data[c.Key] != c.Expect {
			return Result{}
		}
		s.data[c.Key] = c.Value
	}
	return Result{OK: true}
}

// Get reads a key from the applied state.
func (s *Store) Get(key string) Result { return Result{Value: s.data[key], OK: true} }

// Data returns a copy of the map.
func (s *Store) Data() map[string]string {
	out := make(map[string]string, len(s.data))
	for k, v := range s.data {
		out[k] = v
	}
	return out
}

// Encode turns a command into log data.
func (c Command) Encode() []byte {
	b := []byte{byte(c.Op)}
	b = binary.AppendUvarint(b, c.Client)
	b = binary.AppendUvarint(b, c.Seq)
	for _, s := range []string{c.Key, c.Value, c.Expect} {
		b = binary.AppendUvarint(b, uint64(len(s)))
		b = append(b, s...)
	}
	return b
}

var errBadCommand = errors.New("kv: malformed command")

// Decode is the reverse of Encode.
func Decode(b []byte) (Command, error) {
	if len(b) == 0 || Op(b[0]) < Get || Op(b[0]) > CAS {
		return Command{}, errBadCommand
	}
	c := Command{Op: Op(b[0])}
	b = b[1:]
	number := func() (uint64, bool) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return v, true
	}
	var ok bool
	if c.Client, ok = number(); !ok {
		return Command{}, errBadCommand
	}
	if c.Seq, ok = number(); !ok {
		return Command{}, errBadCommand
	}
	for _, field := range []*string{&c.Key, &c.Value, &c.Expect} {
		size, ok := number()
		if !ok || size > uint64(len(b)) {
			return Command{}, errBadCommand
		}
		*field = string(b[:size])
		b = b[size:]
	}
	if len(b) != 0 {
		return Command{}, errBadCommand
	}
	return c, nil
}
