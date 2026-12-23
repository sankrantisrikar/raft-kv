package sim

import (
	"errors"
	"flag"
	"slices"
	"testing"
)

var seeds = flag.Int("seeds", 400, "number of seeds for TestRandomFaults")

func trace(cfg Config) ([]string, Stats, error) {
	var lines []string
	cfg.Record = func(e Event) { lines = append(lines, e.String()) }
	stats, err := Run(cfg)
	return lines, stats, err
}

func TestSameSeedGivesSameTrace(t *testing.T) {
	for seed := uint64(1); seed <= 25; seed++ {
		first, stats1, err1 := trace(RandomConfig(seed))
		second, stats2, err2 := trace(RandomConfig(seed))
		if err1 != nil || err2 != nil {
			t.Fatalf("seed %d: %v, %v", seed, err1, err2)
		}
		if stats1 != stats2 || !slices.Equal(first, second) {
			t.Fatalf("seed %d: two runs differ (%d and %d events)", seed, len(first), len(second))
		}
		if len(first) < 1000 {
			t.Fatalf("seed %d: only %d events, too few to mean anything", seed, len(first))
		}
	}
}

func TestDifferentSeedsDiffer(t *testing.T) {
	first, _, _ := trace(RandomConfig(1))
	second, _, _ := trace(RandomConfig(2))
	if slices.Equal(first, second) {
		t.Fatal("seeds 1 and 2 gave the same trace")
	}
}

func TestRandomFaults(t *testing.T) {
	report := RunMany(1, *seeds, 3, false)
	t.Logf("%+v", report.Total)
	for _, f := range report.Failures {
		var v *Violation
		if !errors.As(f.Err, &v) {
			t.Errorf("seed %d: %v", f.Seed, f.Err)
			continue
		}
		t.Errorf("%v\n  repeat with: go run ./cmd/raftkv sim -seed %d -trace", v, f.Seed)
	}
	if total := report.Total; total.Undecided > 0 {
		t.Errorf("Porcupine gave up on %d histories", total.Undecided)
	}
}
