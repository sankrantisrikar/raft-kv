# Bugs found

**The simulator has found no protocol bug in the consensus core.** The first version of the core passed the first 400 seeds, then 50,000, and every later run. There is no seed to show for a real Raft bug, and this page does not pretend otherwise.

A clean first run is also what a broken simulator looks like. So the next step was to put in 22 bugs on purpose. That check found real weaknesses, in the simulator and not in the core:

| Problem | How it showed | Fix |
|---|---|---|
| Clients gave up on a node after 120 ms. That is shorter than an election, so no client was still waiting when its write was replaced | The bug "answer a write that another entry replaced" survived 20,000 seeds | Client patience now depends on the seed: 120, 400 or 1500 ms |
| Every node handled its messages at once. A step down and the commit of a replacement entry almost never came in one batch | The same bug still survived 40,000 seeds | New fault: a process freezes for 20 to 700 ms, then handles its whole inbox as one batch |
| The specification accepted "not OK" as the answer to a plain write | Found while looking for the reason above | A write must be answered with OK |
| The linearizability search gave up on 4 of the first 400 histories, after 20 s each, because of writes with an unknown outcome | `Undecided: 4` in the test output | Writes that nobody saw are left out first. The full history is searched only if that fails. The reason why this is sound is in `lincheck/lincheck.go` |

After these changes the surviving bug is found (the seed is in [benchmarks.md](benchmarks.md)). There is also a unit test for it, `TestReplacedWriteIsNotReportedAsDone`.

The changes altered what each seed does. So a seed from an older commit does not repeat the same run on a newer one.

## Repeat a failure

A failing run prints its seed. This shows every event of that run:

```bash
go run ./cmd/raftkv sim -seed 42 -trace
```

To see a deliberate bug fail, run for example `go run ./mutation -only "log check"`.
