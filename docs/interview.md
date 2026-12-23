# Interview notes

## The code to know by heart

| Question it answers | Where |
|---|---|
| Who may become leader? | `handleVote` in `raft/election.go` |
| When is an entry committed? | `advanceCommit` in `raft/replication.go` |
| How do two different logs become equal? | `handleAppend`, `storeEntries`, `conflictHint` in `raft/replication.go` |
| Why is a read not stale? | `advanceReads` in `raft/read.go` |
| Why does a crash lose nothing that was promised? | `Handle` in `replica/replica.go` |
| How is a torn write told apart from damage? | `Open` in `storage/wal.go` |
| Why is a retry safe? | `Apply` in `kv/kv.go` |
| How is a whole cluster repeatable? | `after`, `loop` and `runBatch` in `sim/sim.go` |

## Likely questions

**Why must a leader not commit an entry of an old term by counting copies?**
Because a majority can hold it and it can still be replaced. A node with an entry of a later term may win the next election without those copies. Once an entry of the leader's own term is on a majority, no such node can win, and everything before it is safe too. The test is `TestOldTermEntryIsNotCommittedByCounting`.

**Why does a new leader append an empty entry?**
It cannot commit older entries by counting. It also does not know which of them are committed. The empty entry solves both, and reads wait for it.

**How can a read be linearizable without writing to the log?**
The leader starts a round of messages after the read arrives. If a majority answers in the same term, nobody else was elected before the read began, so the leader's committed state is new enough. The cost is one network round trip, shared by all reads that wait.

**Why not a leader lease?**
A lease needs a limit on how much clocks differ. This project makes no such assumption.

**What if the leader sends messages before its own sync?**
It is allowed in Raft if the leader does not count itself until its sync is done. This project syncs first, because the rule is simple and easy to check. It costs latency.

**What does the simulator not prove?**
It samples. No failure in many seeds is evidence, not a proof. It also tests only the faults that it can make. The mutation check measures that: a bug that survives shows a missing fault or a missing check.

**Why is a three-node cluster on one laptop so much slower than one node?**
Each write needs a sync on the leader and then on a follower. Here all three share one drive, so their syncs also slow each other down. Three real machines would not share a drive but would have network delay. That was not measured.

**What happens to a client whose leader dies?**
It gets no answer or "retry", which mean the same: the outcome is unknown. It sends the same number again. If the first try was applied, the saved answer comes back.

**What would break first in production?**
The log grows for ever, and a restart replays all of it. Snapshots are the next feature. Then pre-vote, so that a node that was cut off does not disturb a healthy leader when it returns.

## Three questions to answer without help

1. Draw five nodes where an entry is on three of them and is still lost. Which line of code prevents a wrong commit there?
2. A leader is cut off with one follower. A client reads from it. Walk through what happens to that read, before and after the network heals.
3. The file ends with a bad frame. When may the node cut it off and start, and when must it refuse? Why is one frame per sync needed for this?

## Resume bullets

- Built a replicated key-value store in Go with Raft consensus written from scratch. A deterministic simulator checked the protocol's safety rules and linearizability over 100,000 seeded runs with crashes, partitions and lost disk writes, with no violation.
- Measured the tests with 22 deliberate protocol bugs, all of them caught by the simulator, and showed recovery on a real three-process cluster with SIGKILL and fsync.
