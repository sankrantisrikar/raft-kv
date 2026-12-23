package sim

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"
)

// Failure is a seed that broke a rule.
type Failure struct {
	Seed uint64
	Err  error
}

// Report adds up many runs.
type Report struct {
	Runs     int
	Total    Stats
	Failures []Failure // In seed order.
}

// RunMany runs count seeds from first on. Each run is single-threaded; workers run in
// parallel and share nothing. With stopEarly it stops soon after the first failure; the
// lowest failing seed is still always in the report.
func RunMany(first uint64, count, workers int, stopEarly bool) Report {
	var next atomic.Uint64
	var failed atomic.Bool
	var mu sync.Mutex
	var wg sync.WaitGroup
	var report Report
	for range workers {
		wg.Go(func() {
			for {
				i := next.Add(1) - 1
				if i >= uint64(count) || (stopEarly && failed.Load()) {
					return
				}
				stats, err := Run(RandomConfig(first + i))
				mu.Lock()
				report.Runs++
				report.Total.add(stats)
				if err != nil {
					failed.Store(true)
					report.Failures = append(report.Failures, Failure{first + i, err})
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	slices.SortFunc(report.Failures, func(a, b Failure) int { return cmp.Compare(a.Seed, b.Seed) })
	return report
}

func (s *Stats) add(o Stats) {
	s.Steps += o.Steps
	s.Messages += o.Messages
	s.Dropped += o.Dropped
	s.Duplicated += o.Duplicated
	s.Crashes += o.Crashes
	s.CrashesMidIO += o.CrashesMidIO
	s.Partitions += o.Partitions
	s.Pauses += o.Pauses
	s.Leaders += o.Leaders
	s.Committed += o.Committed
	s.Overwritten += o.Overwritten
	s.Answered += o.Answered
	s.Unknown += o.Unknown
	s.Undecided += o.Undecided
}
