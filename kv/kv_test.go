package kv

import "testing"

func TestCommandsSurviveEncoding(t *testing.T) {
	for _, c := range []Command{
		{Client: 1, Seq: 1, Op: Put, Key: "k", Value: "v"},
		{Client: 1 << 63, Seq: 300, Op: CAS, Key: "", Value: "\x00\xff", Expect: "é"},
	} {
		got, err := Decode(c.Encode())
		if err != nil || got != c {
			t.Errorf("got %+v, %v, want %+v", got, err, c)
		}
	}
}

func FuzzDecode(f *testing.F) {
	f.Add(Command{Client: 7, Seq: 9, Op: Append, Key: "key", Value: "value"}.Encode())
	f.Fuzz(func(t *testing.T, b []byte) {
		if c, err := Decode(b); err == nil {
			if again, err := Decode(c.Encode()); err != nil || again != c {
				t.Fatalf("%+v became %+v, %v", c, again, err)
			}
		}
	})
}

func TestRetryIsAppliedOnce(t *testing.T) {
	s := NewStore()
	c := Command{Client: 1, Seq: 1, Op: Append, Key: "k", Value: "a"}
	s.Apply(c)
	if r := s.Apply(c); !r.OK || s.Get("k").Value != "a" {
		t.Fatalf("after a retry the answer is %+v and the value is %q", r, s.Get("k").Value)
	}
	s.Apply(Command{Client: 1, Seq: 2, Op: Put, Key: "k", Value: "b"})
	if r := s.Apply(c); !r.Stale || s.Get("k").Value != "b" {
		t.Fatalf("an old command was applied again: %+v, value %q", r, s.Get("k").Value)
	}
}

func TestCompareAndSet(t *testing.T) {
	s := NewStore()
	cas := func(seq uint64, expect, value string) bool {
		return s.Apply(Command{Client: 1, Seq: seq, Op: CAS, Key: "k", Expect: expect, Value: value}).OK
	}
	if !cas(1, "", "a") || cas(2, "wrong", "b") || !cas(3, "a", "c") || s.Get("k").Value != "c" {
		t.Fatalf("value is %q", s.Get("k").Value)
	}
}
