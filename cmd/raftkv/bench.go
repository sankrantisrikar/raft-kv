package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sankrantisrikar/raft-kv/api"
	"github.com/sankrantisrikar/raft-kv/client"
	"github.com/sankrantisrikar/raft-kv/cluster"
	"github.com/sankrantisrikar/raft-kv/internal/meta"
	"github.com/sankrantisrikar/raft-kv/storage"
)

const (
	benchKeys = 1000
	valueSize = 100
	warmUp    = 500 * time.Millisecond
)

// setup is one kind of cluster to measure.
type setup struct {
	Name   string `json:"name"`
	Nodes  int    `json:"nodes"`
	NoSync bool   `json:"no_sync"`
	Op     string `json:"op"`
}

var setups = []setup{
	{"3 nodes, writes", 3, false, "put"},
	{"1 node, writes", 1, false, "put"},
	{"3 nodes without sync, writes", 3, true, "put"},
	{"3 nodes, reads", 3, false, "get"},
}

// sample is one timed run. Latencies are in milliseconds.
type sample struct {
	Setup      string  `json:"setup"`
	Clients    int     `json:"clients"`
	Repeat     int     `json:"repeat"`
	Operations int     `json:"operations"`
	Errors     int     `json:"errors"`
	PerSecond  float64 `json:"per_second"`
	P50        float64 `json:"p50_ms"`
	P95        float64 `json:"p95_ms"`
	P99        float64 `json:"p99_ms"`
	Max        float64 `json:"max_ms"`
}

type benchResult struct {
	Meta          meta.Info `json:"meta"`
	LoadAfter     string    `json:"load_average_after"`
	ValueBytes    int       `json:"value_bytes"`
	SecondsPerRun float64   `json:"seconds_per_run"`
	DiskSyncMs    []float64 `json:"disk_sync_ms"`        // One small write plus sync, sorted.
	SharedSyncMs  []float64 `json:"shared_disk_sync_ms"` // The same with three files at once, as in a local cluster.
	Setups        []setup   `json:"setups"`
	Samples       []sample  `json:"samples"`
	FailoverMs    []float64 `json:"failover_ms"` // In trial order.
}

func runBench(args []string) error {
	flags := flag.NewFlagSet("bench", flag.ExitOnError)
	out := flags.String("out", "results/bench.json", "result file")
	repeats := flags.Int("repeats", 5, "runs of each setup")
	length := flags.Duration("time", 2*time.Second, "measured time of each run")
	levels := flags.String("clients", "1,8,64,256", "numbers of clients")
	failovers := flags.Int("failovers", 30, "leader kills to time")
	flags.Parse(args)

	dir, err := os.MkdirTemp("", "raft-kv-bench-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	r := benchResult{Meta: meta.Collect(), ValueBytes: valueSize, SecondsPerRun: length.Seconds(), Setups: setups}
	if r.DiskSyncMs, err = timeDiskSync(filepath.Join(dir, "probe")); err != nil {
		return err
	}
	if r.SharedSyncMs, err = timeSharedSync(dir, 3); err != nil {
		return err
	}
	for repeat := range *repeats {
		for i := range setups { // Start with a different setup each time, to spread slow drift.
			st := setups[(i+repeat)%len(setups)]
			data := filepath.Join(dir, fmt.Sprintf("%d-%d", repeat, i))
			samples, err := measure(binary, data, st, *levels, *length)
			if err != nil {
				return fmt.Errorf("%s: %w", st.Name, err)
			}
			for _, s := range samples {
				s.Repeat = repeat + 1
				fmt.Printf("%-30s %4d clients %8.0f/s  p50 %7.2f  p99 %7.2f ms  errors %d\n", s.Setup, s.Clients, s.PerSecond, s.P50, s.P99, s.Errors)
				r.Samples = append(r.Samples, s)
			}
		}
	}
	if r.FailoverMs, err = timeFailovers(binary, filepath.Join(dir, "failover"), *failovers); err != nil {
		return err
	}
	r.LoadAfter = meta.Collect().Load
	text, err := json.MarshalIndent(r, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(*out, append(text, '\n'), 0o644)
}

func measure(binary, dir string, st setup, levels string, length time.Duration) ([]sample, error) {
	c, err := cluster.Start(binary, dir, st.Nodes, st.NoSync)
	if err != nil {
		return nil, err
	}
	defer c.Stop()
	var samples []sample
	for _, level := range strings.Split(levels, ",") {
		var clients int
		if _, err := fmt.Sscan(level, &clients); err != nil {
			return nil, err
		}
		samples = append(samples, load(c, st, clients, length))
	}
	return samples, nil
}

// load runs a closed loop: each client sends its next operation when the last one is done.
func load(c *cluster.Cluster, st setup, clients int, length time.Duration) sample {
	var mu sync.Mutex
	var wg sync.WaitGroup
	var all []float64
	failures := 0
	begin := time.Now().Add(warmUp)
	end := begin.Add(length)
	value := strings.Repeat("v", valueSize)
	for range clients {
		wg.Go(func() {
			user := client.New(c.Clients)
			defer user.Close()
			var mine []float64
			failed := 0
			for time.Now().Before(end) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				start := time.Now()
				_, err := user.Do(ctx, api.Request{Op: st.Op, Key: fmt.Sprint("key", rand.IntN(benchKeys)), Value: value})
				done := time.Now()
				cancel()
				if done.Before(begin) || done.After(end) {
					continue
				}
				if err != nil {
					failed++
					continue
				}
				mine = append(mine, milliseconds(done.Sub(start)))
			}
			mu.Lock()
			all = append(all, mine...)
			failures += failed
			mu.Unlock()
		})
	}
	wg.Wait()
	slices.Sort(all)
	return sample{
		Setup: st.Name, Clients: clients, Operations: len(all), Errors: failures,
		PerSecond: float64(len(all)) / length.Seconds(),
		P50:       percentile(all, 0.50), P95: percentile(all, 0.95), P99: percentile(all, 0.99), Max: percentile(all, 1),
	}
}

// timeFailovers kills the leader with SIGKILL and measures the time until a write that was
// sent after the kill is confirmed. So it includes how long the client needs to find the new
// leader.
func timeFailovers(binary, dir string, trials int) ([]float64, error) {
	c, err := cluster.Start(binary, dir, 3, false)
	if err != nil {
		return nil, err
	}
	defer c.Stop()
	user := client.New(c.Clients)
	defer user.Close()
	var times []float64
	for range trials {
		leader, err := c.WaitForLeader(5 * time.Second)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		if _, err := user.Do(ctx, api.Request{Op: "put", Key: "before", Value: "x"}); err != nil {
			cancel()
			return nil, err
		}
		time.Sleep(time.Duration(rand.IntN(100)) * time.Millisecond) // Any point of the heartbeat cycle.
		start := time.Now()
		c.Kill(leader)
		_, err = user.Do(ctx, api.Request{Op: "put", Key: "after", Value: "x"})
		cancel()
		if err != nil {
			return nil, err
		}
		times = append(times, milliseconds(time.Since(start)))
		if err := c.Restart(leader); err != nil {
			return nil, err
		}
		time.Sleep(400 * time.Millisecond) // Let the old leader rejoin.
	}
	fmt.Printf("failover, %d trials: %.0f ms\n", trials, times)
	return times, nil
}

func timeDiskSync(path string) ([]float64, error) {
	f, err := storage.OpenFile(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var times []float64
	for range 100 {
		start := time.Now()
		if _, err := f.Write(make([]byte, 200)); err != nil {
			return nil, err
		}
		if err := f.Sync(); err != nil {
			return nil, err
		}
		times = append(times, milliseconds(time.Since(start)))
	}
	slices.Sort(times)
	return times, nil
}

// timeSharedSync does the same with several files at once.
func timeSharedSync(dir string, files int) ([]float64, error) {
	results := make([][]float64, files)
	errs := make([]error, files)
	var wg sync.WaitGroup
	for i := range files {
		wg.Go(func() {
			results[i], errs[i] = timeDiskSync(filepath.Join(dir, fmt.Sprint("shared", i)))
		})
	}
	wg.Wait()
	all := slices.Concat(results...)
	slices.Sort(all)
	return all, errors.Join(errs...)
}

func milliseconds(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[int(p*float64(len(sorted)-1))]
}
