# raft-kv

A key-value store that runs on several machines and keeps every confirmed write when some of them crash or lose contact. The consensus part (Raft) is written from scratch in Go and tested by breaking it in thousands of repeatable ways.

[![ci](https://github.com/sankrantisrikar/raft-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/sankrantisrikar/raft-kv/actions/workflows/ci.yml)

![Five nodes elect a leader, the network splits, one write stays unconfirmed, the logs agree again, and a real leader is killed](docs/media/demo.gif)

This is a recording of the demo running locally ([video](docs/media/demo.mp4)). You can also [click through a recorded run](https://sankrantisrikar.github.io/raft-kv/demo/). That page replays saved data, and nothing is running behind it.

```bash
git clone https://github.com/sankrantisrikar/raft-kv.git
cd raft-kv
make demo
```

Needs Go 1.27. Tested on macOS with Go 1.27.5. The Go tests, the bug check and the simulator also passed in a Linux container (arm64). The page was not tried on Linux. No account, no key, no other service. It starts three node processes and opens a page.

## The problem

One server can lose your data or be offline. Copies on several servers help only if the copies agree, also when a server dies in the middle of a write or half of them cannot reach the other half. The difficult bugs need a rare order of events, so ordinary tests seldom find them, and when they do, the failure does not come back.

## How it works

```mermaid
flowchart LR
    client["Client"] -->|"write or read"| replica["replica: persist, sync, send, apply, answer"]
    replica <-->|"input / output"| core["raft: pure state machine"]
    replica --> disk["Log file"]
    replica <--> net["Other nodes"]
    sim["Simulator: virtual clock, network, disk"] -.->|"replaces"| disk
    sim -.->|"replaces"| net
```

- One leader puts all writes in order. A write is confirmed when a majority has it on disk.
- **The rule that the design depends on:** the consensus core does no work itself. It gets a tick, a message or a request, and returns what to store, send and apply. It has no clock, no goroutine and no hidden randomness, and a test enforces this.
- So a whole cluster can run in one goroutine on a virtual clock. One number, the seed, decides every delay, crash and lost message. A failure can be repeated exactly.
- Reads are linearizable: they never return old data. The leader asks a majority "am I still the leader?" before it answers.
- The real server puts the same code on TCP and real files.

## Results

**Correctness (simulated faults).** 100,000 seeds, no broken rule. Then bugs were put in on purpose, to see if the checks would notice:

<!-- begin:mutation-summary -->
| Deliberate bugs | Found by the simulator | Found by the unit tests | Found by neither |
|---|---|---|---|
| 22 | 22 | 21 | 0 |
<!-- end -->

**Speed (three real processes on one Mac, one shared drive).** Median of 5 runs (lowest to highest):

<!-- begin:bench-short -->
| 64 clients, 100-byte values | Operations per second | p50 ms | p99 ms |
|---|---|---|---|
| 3 nodes, writes | 1,566 (1,473 to 1,781) | 41.0 (36.0 to 43.0) | 55.1 (48.8 to 65.1) |
| 1 node, writes | 9,313 (8,053 to 15,374) | 6.8 (2.6 to 8.0) | 10.4 (8.2 to 15.0) |
| 3 nodes without sync, writes | 9,429 (7,282 to 10,677) | 6.3 (5.7 to 8.0) | 16.7 (12.9 to 23.1) |
| 3 nodes, reads | 86,125 (79,215 to 87,025) | 0.7 (0.7 to 0.7) | 2.0 (1.7 to 2.5) |
<!-- end -->

- Replication with real disk syncs is much slower than one node here. Every write waits for syncs on two nodes, and all nodes share one drive.
- Three nodes without syncs handle about as much as one node with them. That row is a baseline, not an option to use: it can lose confirmed writes in a power cut.
- Other work was running on this Mac during the measurement.

**Failover.** Time from killing the leader to the next confirmed write:

<!-- begin:failover -->
| Leader kills | Median | 90th percentile | Lowest | Highest |
|---|---|---|---|---|
| 30 | 400 ms | 604 ms | 123 ms | 628 ms |
<!-- end -->

Methods, all tables and machine details: [docs/benchmarks.md](docs/benchmarks.md).

## What was tested

| Attempt to break it | Result |
|---|---|
| 100,000 simulated runs with crashes, splits, one-way cuts, lost, repeated and late messages, frozen processes | No rule broken, all client histories linearizable |
| Crash between a write and its sync, or halfway through sending | Nothing that was promised is lost (simulated) |
| Damage to every single byte of the last log frame | The frame is cut off, the rest is kept |
| Damage to every single byte before the last frame | The node refuses to start |
| 22 deliberate bugs in elections, commits, reads, disk and retries | All found by the simulator. One survived at first and led to [a better simulator](docs/bugs-found.md) |
| Four leaders killed with SIGKILL while 6 clients work (real processes) | The real history is linearizable |
| Two of three nodes dead | No answer to a write or a read, as it should be |
| The same seed twice | The same trace, event by event |

The simulator found no protocol bug in the core itself. [docs/bugs-found.md](docs/bugs-found.md) says what it did find.

## Design trade-offs

| Choice | Gains | Costs |
|---|---|---|
| Pure core, one simple outer loop | Repeatable tests, readable code | No parallel disk and network work |
| Sync before sending anything | A one-sentence durability argument | One more disk wait per write |
| Ask a majority for each round of reads | No clock assumption | One network round trip per read |
| Keep the whole log | Simple recovery | The file and the restart time grow for ever |

More in [docs/decisions.md](docs/decisions.md).

## Limitations

- **Not for production.** It is a learning project.
- No snapshots or log compaction. No change of members while running. No pre-vote, so a node that was cut off can force an election when it comes back.
- Random testing is evidence, not proof.
- Lost disk writes are tested only in the simulator. No real power cut was tried. A drive that lies about syncs is not covered.
- All real measurements used one machine. No real network was tested.
- No encryption and no login. The addresses are on localhost by default. Anyone who can reach a node's ports can read and change the data, and can disturb the cluster.
- The table of client numbers is never trimmed.

## Commands

| Command | What it runs |
|---|---|
| `make demo` | Three node processes and the page |
| `make test` | Go tests with the race detector, then the browser tests |
| `make sim` | 100,000 simulated runs, writes `results/sim.json` |
| `make mutation` | The deliberate bugs, writes `results/mutation.json` |
| `make bench` | The real cluster, writes `results/bench.json` |
| `make report` | Copies the numbers into the documents |
| `make lint` | Formatting, vet, staticcheck, ruff, and documents against results |
| `make record` | Screenshots, video and replay from a real run |

Try a cluster by hand after `make build`: start `./bin/raftkv serve -id 1 -dir data/1`, and the same with 2 and 3, in three terminals. Then `./bin/raftkv do put color red` and `./bin/raftkv do get color`.

| Folder | Contents |
|---|---|
| `raft` | The consensus core. Start reading here |
| `replica`, `storage`, `kv` | Order of work, log file, key-value store |
| `sim`, `lincheck`, `mutation` | Simulator, linearizability check, deliberate bugs |
| `server`, `client`, `cluster`, `api` | Real nodes and clients |
| `demo`, `web`, `timeline` | The page |

Interview notes: [docs/interview.md](docs/interview.md).

## Credits and license

Built by Srikar Sankranti with substantial help from Claude, Anthropic's AI model, which wrote much of the code, tests and documentation under my direction.

Raft is by Diego Ongaro and John Ousterhout ([paper](https://raft.github.io/raft.pdf)). The linearizability checker is [Porcupine](https://github.com/anishathalye/porcupine) by Anish Athalye (MIT License), the only Go dependency. All data is generated. The code is under the [MIT License](LICENSE).
