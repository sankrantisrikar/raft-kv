// Command raftkv runs the store, the simulator, the benchmark and the demo page.
package main

import (
	"fmt"
	"os"
)

var commands = []struct {
	name, about string
	run         func(args []string) error
}{
	{"demo", "open the demo page with a real cluster behind it", runDemo},
	{"serve", "run one node", runServe},
	{"do", "run one operation: get k, put k v, append k v, cas k old new", runDo},
	{"bench", "measure a real cluster on this machine", runBench},
	{"sim", "run the simulator on one or many seeds", runSim},
}

func main() {
	if len(os.Args) > 1 {
		for _, c := range commands {
			if c.name == os.Args[1] {
				if err := c.run(os.Args[2:]); err != nil {
					fmt.Fprintln(os.Stderr, "raftkv:", err)
					os.Exit(1)
				}
				return
			}
		}
	}
	fmt.Fprintln(os.Stderr, "usage: raftkv <command> [flags]")
	for _, c := range commands {
		fmt.Fprintf(os.Stderr, "  %-8s %s\n", c.name, c.about)
	}
	os.Exit(2)
}
