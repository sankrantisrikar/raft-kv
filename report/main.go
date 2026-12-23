// Command report copies numbers from results/*.json into the documents. With -check it only
// compares, so that CI notices a table that does not match its result file.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

type machine struct {
	Date   string
	Commit string
	Dirty  bool `json:"uncommitted_changes"`
	CPU    string
	Cores  int
	OS     string
	Go     string
	Load   string `json:"load_average"`
}

func (m machine) String() string {
	commit := "commit `" + m.Commit + "`"
	if m.Dirty {
		commit += " with uncommitted changes"
	}
	return fmt.Sprintf("%s, %d cores, %s, %s, %s, %s. Load average at the start: %s.",
		m.CPU, m.Cores, m.OS, m.Go, m.Date[:10], commit, m.Load)
}

type simulation struct {
	Meta     machine
	Runs     int
	Seconds  float64
	Failures []any
	Total    map[string]int
}

type mutation struct {
	Meta     machine
	MaxSeeds int `json:"max_seeds"`
	Control  struct{ Runs int }
	Mutants  []struct {
		Name      string
		File      string
		Simulator bool `json:"caught_by_simulator"`
		Seed      uint64
		Rule      string
		Unit      bool `json:"caught_by_unit_tests"`
	}
}

type benchmark struct {
	Meta       machine
	LoadAfter  string    `json:"load_average_after"`
	DiskSyncMs []float64 `json:"disk_sync_ms"`
	SharedMs   []float64 `json:"shared_disk_sync_ms"`
	Setups     []struct{ Name string }
	Samples    []struct {
		Setup     string
		Clients   int
		Errors    int
		PerSecond float64 `json:"per_second"`
		P50       float64 `json:"p50_ms"`
		P99       float64 `json:"p99_ms"`
	}
	FailoverMs []float64 `json:"failover_ms"`
}

func main() {
	check := flag.Bool("check", false, "compare only, change nothing")
	flag.Parse()
	if err := run(*check); err != nil {
		fmt.Fprintln(os.Stderr, "report:", err)
		os.Exit(1)
	}
}

func run(check bool) error {
	var s simulation
	var m mutation
	var b benchmark
	for name, target := range map[string]any{"sim": &s, "mutation": &m, "bench": &b} {
		text, err := os.ReadFile("results/" + name + ".json")
		if err != nil {
			return err
		}
		if err := json.Unmarshal(text, target); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	blocks := map[string]string{
		"sim": simTable(s), "mutation": mutationTable(m), "mutation-summary": mutationSummary(m),
		"bench": benchTable(b), "bench-short": benchShort(b), "failover": failover(b),
	}
	for _, path := range []string{"README.md", "docs/benchmarks.md"} {
		if err := fill(path, blocks, check); err != nil {
			return err
		}
	}
	return compareReplay()
}

var marker = regexp.MustCompile(`(?s)<!-- begin:([a-z-]+) -->\n.*?<!-- end -->`)

func fill(path string, blocks map[string]string, check bool) error {
	old, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var missing error
	fresh := marker.ReplaceAllStringFunc(string(old), func(found string) string {
		name := marker.FindStringSubmatch(found)[1]
		text, ok := blocks[name]
		if !ok {
			missing = fmt.Errorf("%s: no block named %s", path, name)
		}
		return "<!-- begin:" + name + " -->\n" + text + "\n<!-- end -->"
	})
	if missing != nil || fresh == string(old) {
		return missing
	}
	if check {
		return fmt.Errorf("%s does not match results/. Run: go run ./report", path)
	}
	return os.WriteFile(path, []byte(fresh), 0o644)
}

// compareReplay makes sure that the published replay is the current page with current numbers.
func compareReplay() error {
	for _, pattern := range []string{"web/*.js", "web/*.css", "results/*.json"} {
		sources, err := filepath.Glob(pattern)
		if err != nil {
			return err
		}
		for _, source := range sources {
			copied := filepath.Join("docs/demo", strings.TrimPrefix(source, "web/"))
			want, err := os.ReadFile(source)
			if err != nil {
				return err
			}
			if got, err := os.ReadFile(copied); err != nil || string(got) != string(want) {
				return fmt.Errorf("%s differs from %s. Run: make record", copied, source)
			}
		}
	}
	return nil
}

func simTable(s simulation) string {
	t := s.Total
	rows := [][]string{
		{"Simulated runs (one seed each)", count(s.Runs)},
		{"Broken rules", count(len(s.Failures))},
		{"Histories that the linearizability check could not decide", count(t["undecided"])},
		{"Batches handled, each followed by all checks", count(t["steps"])},
		{"Node crashes", count(t["crashes"])},
		{"of these, during a disk operation or a send", count(t["crashes_mid_io"])},
		{"Partitions", count(t["partitions"])},
		{"Process freezes", count(t["pauses"])},
		{"Messages sent, lost, duplicated", count(t["messages"]) + ", " + count(t["dropped"]) + ", " + count(t["duplicated"])},
		{"Leaders elected", count(t["leaders"])},
		{"Entries committed", count(t["committed"])},
		{"Uncommitted entries that lost their place to another entry", count(t["overwritten"])},
		{"Client operations with an answer", count(t["answered"])},
		{"Client operations without an answer (outcome unknown)", count(t["unknown"])},
	}
	return table([]string{"Measure", "Count"}, rows) + fmt.Sprintf("\n\nAll simulated. It took %.0f s with 3 workers. %s", s.Seconds, s.Meta)
}

func mutationTable(m mutation) string {
	var rows [][]string
	for _, x := range m.Mutants {
		rule, seed, unit := "**not found**", "none", "no"
		if x.Simulator {
			rule, seed = x.Rule, count(int(x.Seed))
		}
		if x.Unit {
			unit = "yes"
		}
		rows = append(rows, []string{x.Name, "`" + x.File + "`", rule, seed, unit})
	}
	return table([]string{"Bug put in on purpose", "File", "Rule that broke in the simulator", "First seed", "Unit tests fail too"}, rows) +
		fmt.Sprintf("\n\nControl: the unchanged code passed %s seeds and all unit tests. Up to %s seeds per bug. %s", count(m.Control.Runs), count(m.MaxSeeds), m.Meta)
}

func mutationSummary(m mutation) string {
	bySim, byUnit, survived := 0, 0, 0
	for _, x := range m.Mutants {
		if x.Simulator {
			bySim++
		}
		if x.Unit {
			byUnit++
		}
		if !x.Simulator && !x.Unit {
			survived++
		}
	}
	return table([]string{"Deliberate bugs", "Found by the simulator", "Found by the unit tests", "Found by neither"},
		[][]string{{count(len(m.Mutants)), count(bySim), count(byUnit), count(survived)}})
}

// spread is the median of the repeats with the lowest and highest.
func (b benchmark) spread(setup string, clients int, pick func(int) float64, format string) string {
	var values []float64
	for i, s := range b.Samples {
		if s.Setup == setup && s.Clients == clients {
			values = append(values, pick(i))
		}
	}
	slices.Sort(values)
	f := func(v float64) string {
		if format == "count" {
			return count(int(v + 0.5))
		}
		return fmt.Sprintf(format, v)
	}
	return fmt.Sprintf("%s (%s to %s)", f(values[len(values)/2]), f(values[0]), f(values[len(values)-1]))
}

func (b benchmark) levels() []int {
	var levels []int
	for _, s := range b.Samples {
		if !slices.Contains(levels, s.Clients) {
			levels = append(levels, s.Clients)
		}
	}
	return levels
}

func benchTable(b benchmark) string {
	var rows [][]string
	errors := 0
	for _, s := range b.Samples {
		errors += s.Errors
	}
	for _, setup := range b.Setups {
		for _, clients := range b.levels() {
			rows = append(rows, []string{setup.Name, count(clients),
				b.spread(setup.Name, clients, func(i int) float64 { return b.Samples[i].PerSecond }, "count"),
				b.spread(setup.Name, clients, func(i int) float64 { return b.Samples[i].P50 }, "%.2f"),
				b.spread(setup.Name, clients, func(i int) float64 { return b.Samples[i].P99 }, "%.2f")})
		}
	}
	repeats := len(b.Samples) / len(rows)
	return table([]string{"Setup", "Clients", "Operations per second", "p50 ms", "p99 ms"}, rows) +
		fmt.Sprintf("\n\nMedian of %d runs (lowest to highest). %d failed operations. One small write plus sync on this disk alone: median %.1f ms, p99 %.1f ms. The same with three files at once: median %.1f ms, p99 %.1f ms. %s After: %s.",
			repeats, errors, b.DiskSyncMs[len(b.DiskSyncMs)/2], b.DiskSyncMs[len(b.DiskSyncMs)*99/100],
			b.SharedMs[len(b.SharedMs)/2], b.SharedMs[len(b.SharedMs)*99/100], b.Meta, b.LoadAfter)
}

func benchShort(b benchmark) string {
	const clients = 64
	var rows [][]string
	for _, setup := range b.Setups {
		rows = append(rows, []string{setup.Name,
			b.spread(setup.Name, clients, func(i int) float64 { return b.Samples[i].PerSecond }, "count"),
			b.spread(setup.Name, clients, func(i int) float64 { return b.Samples[i].P50 }, "%.1f"),
			b.spread(setup.Name, clients, func(i int) float64 { return b.Samples[i].P99 }, "%.1f")})
	}
	return table([]string{"64 clients, 100-byte values", "Operations per second", "p50 ms", "p99 ms"}, rows)
}

func failover(b benchmark) string {
	v := slices.Clone(b.FailoverMs)
	slices.Sort(v)
	return table([]string{"Leader kills", "Median", "90th percentile", "Lowest", "Highest"}, [][]string{{
		count(len(v)), fmt.Sprintf("%.0f ms", v[len(v)/2]), fmt.Sprintf("%.0f ms", v[len(v)*9/10]),
		fmt.Sprintf("%.0f ms", v[0]), fmt.Sprintf("%.0f ms", v[len(v)-1])}})
}

func table(head []string, rows [][]string) string {
	lines := []string{"| " + strings.Join(head, " | ") + " |", strings.Repeat("|---", len(head)) + "|"}
	for _, r := range rows {
		lines = append(lines, "| "+strings.Join(r, " | ")+" |")
	}
	return strings.Join(lines, "\n")
}

func count(n int) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
