# Design and decisions

Written before the code (24 December 2026), then updated where the build changed something.

## The one rule

The consensus core in `raft/` is a pure state machine. The input is a tick, a message, a batch of commands or a read. The output says what to persist, what to send, what to apply and which reads may be answered. It has no goroutines, no clock, no file or network access and no loop over a map. The only randomness is the election timeout, drawn from a source that the caller passes in.

Because of that rule, one test process can run a whole cluster in one goroutine on a virtual clock, break it in thousands of ways, and repeat any failure from a single number: the seed.

## Layers

| Package | Job | Pure? |
|---|---|---|
| `raft` | Election, replication, commit rule, read confirmation | Yes |
| `kv` | Commands, the map, one saved answer per client so that a retry is not applied twice | Yes |
| `storage` | Write-ahead log: checksummed frames, one frame per sync, recovery after a torn write | Uses a small file interface |
| `replica` | Order of work: persist, sync, send, apply, answer | Uses interfaces |
| `sim` | Virtual clock, faulty network, faulty disk, clients, invariant checks | Deterministic |
| `server`, `client` | Real TCP and real files around the same `replica` | No |

`replica`, `storage`, `kv` and `raft` are the same code in the simulator and in the real server. Only the network, the clock and the file are replaced.

## Decisions

1. **Persist and sync before sending.** Everything in an output is written and synced before any message or client answer leaves. A leader does not send in parallel with its own disk write. This costs one disk flush of latency and makes the durability argument one sentence long.
2. **Group commit.** The server takes every waiting input, steps the core for each, and does one sync for all of them. Nothing leaves before that sync, so rule 1 still holds.
3. **Commit rule.** A leader counts replicas only for entries of its own term (Raft paper, section 5.4.2). A new leader appends an empty entry so that older entries commit quickly.
4. **Linearizable reads: ReadIndex with a heartbeat round.** A read waits for a round of append messages that starts after the read arrived. When a majority has answered that round in the same term, no newer leader could have committed anything before the read began. The leader must also have committed an entry of its own term. Then the read is answered from the applied state. The index is taken at confirmation, not at arrival; a later index is still a correct answer and there is less to store. No clock assumption is made, so leases are not used.
5. **Retries.** Each client numbers its commands. The state machine stores the last number and answer per client. This table grows with the number of clients and is never trimmed.
6. **Follower truncates only on a real conflict,** and answers with the index that the message proved, not with its own last index.
7. **Fast backup.** A rejection carries the first index of the conflicting term, so one round trip skips a whole term.
8. **One checksummed frame per sync.** At most one frame can be unsynced at a crash. So a bad last frame is a torn write and is cut off. A bad frame with a good frame after it is damage to synced data, and the node refuses to start.
9. **A disk error stops the node.** After a failed sync the state of the file is unknown, so it does not retry.
10. **Mutation check by source overlay.** Deliberate bugs are text patches applied with `go build -overlay`. The core has no test switches.

11. **The simulated clients and nodes are sometimes slow.** Added during the build, because one deliberate bug survived without it. See [bugs-found.md](bugs-found.md).
12. **JSON lines for clients, gob between nodes.** Clients can be written in any language or typed by hand. Nodes are always this program, so the standard library's binary format is enough.
13. **One page, one view.** A simulated run and the real cluster use the same picture. The page has no build step and no library.
14. **Speed was not tuned after measuring.** Three nodes on one drive are slow, because each write waits for several syncs in a row. Sending while the leader syncs would help and is correct if the leader counts itself later. It was left out to keep rule 1 simple.

## Supported fault model

Message loss, duplication, delay and reordering. Partitions, including one-way ones. Process crash at any point, including between a write and its sync. Loss or tearing of bytes that were not synced. Restart with the same disk.

Not covered: a disk that reports a sync it did not do, silent damage to the last synced frame, a lost or replaced disk, or a node that lies (Byzantine faults).

## Out of scope

- Snapshots and log compaction: not built. The log grows for ever and a restart replays it.
- Membership changes, pre-vote, leadership transfer, leases.
- Authentication and encryption between nodes or clients. The servers listen on localhost only by default.
- Production use.

## Milestones

1. Core with unit tests and a purity test. 2. Storage, state machine, replica. 3. Simulator, invariants, Porcupine. 4. Mutation check. 5. TCP server, client and benchmark. 6. Page, recording and documents.

## Baseline

The benchmark compares three nodes with sync against one node with sync (the cost of replication) and three nodes without sync (the cost of durability). The mutation check has a control run of the unchanged code.

## Data

All keys and values are generated. There is no external dataset.
