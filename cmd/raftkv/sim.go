package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/sankrantisrikar/raft-kv/internal/meta"
	"github.com/sankrantisrikar/raft-kv/sim"
)

type simFailure struct {
	Seed   uint64 `json:"seed"`
	Rule   string `json:"rule"`
	Detail string `json:"detail"`
}

type simResult struct {
	Meta      meta.Info    `json:"meta"`
	FirstSeed uint64       `json:"first_seed"`
	Runs      int          `json:"runs"`
	Seconds   float64      `json:"seconds"`
	Total     sim.Stats    `json:"total"`
	Failures  []simFailure `json:"failures"`
}

func runSim(args []string) error {
	flags := flag.NewFlagSet("sim", flag.ExitOnError)
	seed := flags.Uint64("seed", 1, "first seed")
	count := flags.Int("seeds", 1, "number of seeds")
	workers := flags.Int("workers", 3, "seeds to run at the same time")
	trace := flags.Bool("trace", false, "print every event of the first seed")
	stop := flags.Bool("stop", false, "stop at the first failing seed")
	out := flags.String("out", "", "write the result to this JSON file")
	flags.Parse(args)

	if *trace {
		cfg := sim.RandomConfig(*seed)
		cfg.Record = func(e sim.Event) { fmt.Println(e) }
		stats, err := sim.Run(cfg)
		fmt.Printf("%+v\n", stats)
		return err
	}
	start := time.Now()
	report := sim.RunMany(*seed, *count, *workers, *stop)
	result := simResult{
		Meta: meta.Collect(), FirstSeed: *seed, Runs: report.Runs,
		Seconds: time.Since(start).Seconds(), Total: report.Total, Failures: []simFailure{},
	}
	for _, f := range report.Failures {
		item := simFailure{Seed: f.Seed, Detail: f.Err.Error()}
		var v *sim.Violation
		if errors.As(f.Err, &v) {
			item.Rule, item.Detail = v.Rule, v.Detail
		}
		result.Failures = append(result.Failures, item)
	}
	text, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(text))
	if *out != "" {
		if err := os.WriteFile(*out, append(text, '\n'), 0o644); err != nil {
			return err
		}
	}
	if n := len(result.Failures); n > 0 {
		return fmt.Errorf("%d of %d seeds broke a rule. Repeat the first with: raftkv sim -seed %d -trace",
			n, report.Runs, result.Failures[0].Seed)
	}
	if report.Total.Undecided > 0 {
		return fmt.Errorf("the linearizability check gave up on %d histories", report.Total.Undecided)
	}
	return nil
}
