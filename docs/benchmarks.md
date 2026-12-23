# Benchmarks and test results

Every table is generated from a file in `results/` by `go run ./report`. `make lint` fails if a table and its file differ.

## 1. Simulation (simulated network, disk and clock)

Command: `make sim`. File: `results/sim.json`.

<!-- begin:sim -->
| Measure | Count |
|---|---|
| Simulated runs (one seed each) | 100,000 |
| Broken rules | 0 |
| Histories that the linearizability check could not decide | 0 |
| Batches handled, each followed by all checks | 209,770,773 |
| Node crashes | 752,810 |
| of these, during a disk operation or a send | 478,251 |
| Partitions | 952,004 |
| Process freezes | 274,353 |
| Messages sent, lost, duplicated | 103,298,030, 13,304,026, 8,189,829 |
| Leaders elected | 542,982 |
| Entries committed | 4,168,538 |
| Uncommitted entries that lost their place to another entry | 165,122 |
| Client operations with an answer | 5,638,866 |
| Client operations without an answer (outcome unknown) | 324,723 |

All simulated. It took 166 s with 3 workers. Apple M4, 10 cores, darwin/arm64, go1.27.5, 2026-12-23, commit `f613394`. Load average at the start: 8.89 7.92 6.44.
<!-- end -->

Each seed chooses 3 or 5 nodes, 2 to 5 clients, 1 to 3 keys, loss up to 25 %, duplication up to 20 %, delays up to 400 ms, and how often faults come. Faults stop after 2 to 5 virtual seconds. Then all clients must get an answer and all nodes must reach the same log and data.

After every batch that a node handles, these are checked:

| Rule | Check |
|---|---|
| Election safety | No two nodes ever lead the same term |
| Log matching | An index and term always mean the same data and the same term before it, in every log ever seen |
| Leader completeness | Every later leader has every entry committed in an earlier term |
| State machine safety | All nodes apply the same entry at each index, also after a restart |

At the end of each run: linearizability of all client answers (with [Porcupine](https://github.com/anishathalye/porcupine)), equal data on all nodes, and recovery. A write without an answer may count at any later time or never.

The same 100,000 seeds were also run once in a Linux container (arm64, 2 cores). Every count in the table was the same.

No violation in these runs is evidence, not a proof. The runs are random samples.

## 2. Deliberate bugs

Command: `make mutation`. File: `results/mutation.json`. Each bug is a text patch that only the compiler sees. The control run of the unchanged code comes first, and the check stops if it fails.

<!-- begin:mutation -->
| Bug put in on purpose | File | Rule that broke in the simulator | First seed | Unit tests fail too |
|---|---|---|---|---|
| vote without the log check | `raft/election.go` | leader completeness | 1 | yes |
| vote for two candidates in one term | `raft/election.go` | election safety | 22 | yes |
| win an election one vote short | `raft/election.go` | election safety | 1 | yes |
| do not store the vote | `raft/election.go` | election safety | 756 | yes |
| new leader adds no empty entry | `raft/election.go` | recovery | 3 | yes |
| new leader keeps old match indexes | `raft/election.go` | recovery | 1,201 | no |
| commit an old-term entry by counting | `raft/replication.go` | state machine safety | 3,172 | yes |
| commit with one copy too few | `raft/replication.go` | state machine safety | 1 | yes |
| accept entries without the previous-term check | `raft/replication.go` | state machine safety | 1 | yes |
| follower commits past what the message proved | `raft/replication.go` | state machine safety | 4 | yes |
| follower confirms its whole log | `raft/replication.go` | recovery | 5 | yes |
| cut the log on every append | `raft/replication.go` | assertion | 1 | yes |
| never back up after a rejection | `raft/replication.go` | recovery | 1 | yes |
| act on messages from old terms | `raft/node.go` | election safety | 28 | yes |
| answer reads without asking a majority | `raft/read.go` | linearizability | 88 | yes |
| read joins a round that already started | `raft/node.go` | linearizability | 42 | yes |
| read before committing in the current term | `raft/read.go` | linearizability | 10 | yes |
| never sync | `storage/wal.go` | restart | 1 | yes |
| send before the sync | `replica/replica.go` | recovery | 35 | yes |
| leave a torn frame in the file | `storage/wal.go` | restart | 4 | yes |
| answer a write that another entry replaced | `replica/replica.go` | linearizability | 1,547 | yes |
| apply a retried command twice | `kv/kv.go` | linearizability | 1 | yes |

Control: the unchanged code passed 20,000 seeds and all unit tests. Up to 20,000 seeds per bug. Apple M4, 10 cores, darwin/arm64, go1.27.5, 2026-12-23, commit `0af6b01`. Load average at the start: 7.40 7.74 6.51.
<!-- end -->

The bugs were chosen by the author, and the simulator was improved after one of them survived ([bugs-found.md](bugs-found.md)). So this is not an unbiased estimate of how many unknown bugs it would find. The seeds are always tried from 1 upwards, and "first seed" shows how rare a bug is.

## 3. A real cluster on one machine

Command: `make bench`. File: `results/bench.json`. Each node is its own process with its own file. Clients and nodes talk over TCP on localhost. Each client sends the next operation when the last one is answered. Values have 100 bytes, and there are 1000 keys. The order of the setups changes in every repeat. The first half second of each run is not counted.

<!-- begin:bench -->
| Setup | Clients | Operations per second | p50 ms | p99 ms |
|---|---|---|---|---|
| 3 nodes, writes | 1 | 96 (77 to 107) | 11.01 (8.06 to 11.47) | 13.97 (12.09 to 20.00) |
| 3 nodes, writes | 8 | 204 (135 to 209) | 40.94 (38.13 to 42.82) | 52.10 (50.06 to 528.61) |
| 3 nodes, writes | 64 | 1,566 (1,473 to 1,781) | 41.02 (36.01 to 43.05) | 55.09 (48.78 to 65.09) |
| 3 nodes, writes | 256 | 6,275 (5,910 to 6,833) | 41.81 (36.33 to 43.02) | 51.52 (48.20 to 72.18) |
| 1 node, writes | 1 | 268 (259 to 339) | 3.96 (3.02 to 3.99) | 4.67 (4.34 to 5.28) |
| 1 node, writes | 8 | 1,084 (1,028 to 1,900) | 7.08 (4.05 to 7.99) | 9.27 (8.00 to 14.06) |
| 1 node, writes | 64 | 9,313 (8,053 to 15,374) | 6.84 (2.60 to 7.98) | 10.43 (8.20 to 14.99) |
| 1 node, writes | 256 | 34,339 (32,298 to 64,571) | 7.07 (2.87 to 7.65) | 11.96 (8.93 to 31.85) |
| 3 nodes without sync, writes | 1 | 4,669 (3,864 to 6,382) | 0.19 (0.13 to 0.23) | 0.60 (0.48 to 0.70) |
| 3 nodes without sync, writes | 8 | 6,792 (5,635 to 7,394) | 1.16 (1.06 to 1.34) | 2.51 (2.28 to 3.64) |
| 3 nodes without sync, writes | 64 | 9,429 (7,282 to 10,677) | 6.35 (5.67 to 7.95) | 16.67 (12.89 to 23.14) |
| 3 nodes without sync, writes | 256 | 9,242 (8,467 to 10,162) | 25.89 (22.71 to 27.41) | 63.78 (54.06 to 105.78) |
| 3 nodes, reads | 1 | 7,416 (6,737 to 11,254) | 0.13 (0.08 to 0.14) | 0.21 (0.15 to 0.27) |
| 3 nodes, reads | 8 | 27,976 (26,849 to 28,784) | 0.28 (0.27 to 0.29) | 0.49 (0.47 to 0.60) |
| 3 nodes, reads | 64 | 86,125 (79,215 to 87,025) | 0.68 (0.66 to 0.71) | 1.96 (1.67 to 2.48) |
| 3 nodes, reads | 256 | 103,046 (99,365 to 112,893) | 2.20 (2.00 to 2.26) | 7.22 (6.56 to 7.63) |

Median of 5 runs (lowest to highest). 0 failed operations. One small write plus sync on this disk alone: median 4.0 ms, p99 5.8 ms. The same with three files at once: median 11.0 ms, p99 16.0 ms. Apple M4, 10 cores, darwin/arm64, go1.27.5, 2026-12-23, commit `0af6b01`. Load average at the start: 7.39 6.68 6.46. After: 7.44 8.02 7.15.
<!-- end -->

How to read this:

- **One node, writes** is the baseline without replication. **Three nodes without sync** is the baseline without durability. It is unsafe if the machine loses power.
- All three nodes share one drive and one CPU with the clients. The disk line under the table shows how much slower a sync is when three files sync at once. Three real machines would have separate drives, but also real network delay. This was not measured.
- A write waits for the leader's sync, then a follower's sync. If either is already busy with an earlier batch, it waits for that one too. With several clients the median is about 40 ms, close to four of the slower syncs in a row. That explanation fits the numbers, but the single waits were not traced. It is the price of the rule "sync before anything is sent".
- More clients raise throughput much more than latency, because all writes that wait share one sync.
- Reads do not touch the disk. They need one round of messages, shared by all waiting reads.
- On macOS, Go's `Sync` uses `F_FULLFSYNC`, which also empties the drive's cache. It is slower than `fsync` on most Linux systems. Do not compare these numbers with those of other systems.
- Other work was running on this Mac. The load average is under the table.
- A closed loop hides waiting time: while a client waits, it sends nothing. So the tail latencies would be higher under a fixed arrival rate.

## 4. Failover

The leader gets SIGKILL. The time ends when a write that was sent after the kill is confirmed. It includes the election timeout (150 to 300 ms, random), the election, and the client's search for the new leader. The same run, file `results/bench.json`:

<!-- begin:failover -->
| Leader kills | Median | 90th percentile | Lowest | Highest |
|---|---|---|---|---|
| 30 | 400 ms | 604 ms | 123 ms | 628 ms |
<!-- end -->

SIGKILL stops a process but not the operating system, so data that was written and not synced survives it. Loss of unsynced data is tested only in the simulator.
