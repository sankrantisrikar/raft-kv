package sim

import (
	"strings"
	"testing"

	"github.com/sankrantisrikar/raft-kv/timeline"
)

// The guided demo makes claims about its run. This test checks them against the recording.
func TestStoryShowsWhatItsTextSays(t *testing.T) {
	line, err := RecordStory(StorySeed)
	if err != nil {
		t.Fatal(err)
	}
	if len(line.Chapters) != 6 {
		t.Fatalf("%d chapters, want 6", len(line.Chapters))
	}
	timeOf := func(kind, text string) float64 {
		for _, e := range line.Events {
			if e.Kind == kind && strings.Contains(e.Text, text) {
				return e.Time
			}
		}
		t.Fatalf("no %s event with %q", kind, text)
		return 0
	}
	green, blue := timeOf("told", "green"), timeOf("told", "blue")
	if heal := timeOf("heal", ""); green > heal || blue < heal {
		t.Errorf("green confirmed at %.0f, split healed at %.0f, blue confirmed at %.0f: want that order", green, heal, blue)
	}
	timeOf("told", `color is "blue"`)
	timeOf("told", "size")
	timeOf("restart", "")
	leaders := 0
	for _, e := range line.Events {
		if e.Kind == "leader" {
			leaders++
		}
	}
	if leaders != 3 {
		t.Errorf("%d leaders, the text describes 3", leaders)
	}
	replaced := false
	for _, f := range line.Frames {
		if hasUncommitted(f, "put color blue") && f.Time < green {
			replaced = true
		}
	}
	if !replaced {
		t.Error("the unconfirmed write never appeared in a log before green was confirmed")
	}
}

func hasUncommitted(f timeline.Frame, text string) bool {
	for _, e := range f.Log {
		if e.Text == text && e.Index > f.Commit {
			return true
		}
	}
	return false
}
