package lincheck

import (
	"testing"

	"github.com/sankrantisrikar/raft-kv/kv"
)

func TestVerdicts(t *testing.T) {
	put := func(v string) kv.Command { return kv.Command{Client: 1, Op: kv.Put, Key: "k", Value: v} }
	get := kv.Command{Client: 2, Op: kv.Get, Key: "k"}
	ok := kv.Result{OK: true}
	saw := func(v string) kv.Result { return kv.Result{OK: true, Value: v} }

	cases := []struct {
		name  string
		build func(h *History)
		want  Verdict
	}{
		{"read after write", func(h *History) {
			h.Answered(put("a "), 1, 2, ok)
			h.Answered(get, 3, 4, saw("a "))
		}, Linearizable},
		{"stale read", func(h *History) {
			h.Answered(put("a "), 1, 2, ok)
			h.Answered(put("b "), 3, 4, ok)
			h.Answered(get, 5, 6, saw("a "))
		}, Broken},
		{"lost write", func(h *History) {
			h.Answered(put("a "), 1, 2, ok)
			h.Answered(get, 3, 4, saw(""))
		}, Broken},
		{"unanswered write that took effect late", func(h *History) {
			h.GaveUp(put("a "), 1)
			h.Answered(get, 3, 4, saw(""))
			h.Answered(get, 5, 6, saw("a "))
		}, Linearizable},
		{"unanswered write that came and went", func(h *History) {
			h.GaveUp(put("a "), 1)
			h.Answered(get, 3, 4, saw("a "))
			h.Answered(get, 5, 6, saw(""))
		}, Broken},
		{"failed compare-and-set explained only by an unseen write", func(h *History) {
			h.GaveUp(put("a "), 1)
			h.Answered(kv.Command{Client: 3, Op: kv.CAS, Key: "k", Expect: "", Value: "b "}, 2, 3, kv.Result{})
		}, Linearizable},
	}
	for _, c := range cases {
		var h History
		c.build(&h)
		if got := h.Check(); got != c.want {
			t.Errorf("%s: verdict %d, want %d", c.name, got, c.want)
		}
	}
}
