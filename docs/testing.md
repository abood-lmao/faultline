# Testing

faultline is tested at three depths: the Raft state machine against the paper's rules, one cluster simulated from a seed, and three real processes on loopback. The numbers below are from a run on the machine in [benchmarks](benchmarks.md).

## Contents

- [The state machine](#the-state-machine)
- [The simulator](#the-simulator)
- [Injected bugs](#injected-bugs)
- [Linearizability](#linearizability)
- [A real cluster](#a-real-cluster)
- [Fuzzing](#fuzzing)

## The state machine

`go test ./internal/raft/` is table-driven. It covers election, the log-matching reject path, the fast backup hint, snapshots, ReadIndex (including an acknowledgement of an earlier heartbeat, which must not confirm a read), and the sequence in Figure 8 of the Raft paper. `TestCommitOldTermBugCommitsByCount` checks that the injected bug does commit in that sequence and that the real rule does not. `TestSkipPersistVoteGrantsTwice` checks the vote bug the same way.

## The simulator

`TestSeeds` runs a cluster from each seed in `1..N`. The default `N` is 200, 50 with `-short`, or whatever `FAULTLINE_SEEDS` is set to. One run on this machine with `FAULTLINE_SEEDS=40`:

```text
40 seeds: 43633 client ops, 551 crashes, 103 partitions, 268 leader terms
```

That took 1.6 seconds. A failing seed is printed with the command that repeats it:

```text
faultline sim --seed N --trace out.json
```

The same seed with and without a trace produces the same fingerprint. A different seed does not.

During the run the simulator checks:

| Check | What it means |
| --- | --- |
| election safety | one leader per term |
| log matching | two logs that agree at an index agree on the prefix |
| leader completeness | a leader of term T has every entry committed in a term below T |
| state machine safety | an index is applied as the same command everywhere |
| linearizability | the client history has a legal total order |

Leader completeness ignores entries committed in a term above T. A paused candidate can learn that it won only after a newer leader has committed a longer log. That is not a violation.

## Injected bugs

`TestCanariesAreFound` searches seeds until each bug breaks a check that the same seed survives with the bug off. The default bound is 400 seeds, 80 with `-short`, or `FAULTLINE_CANARY_SEEDS`. On this machine:

| Bug | Seed | What failed |
| --- | --- | --- |
| `skip-persist-vote` | 6 | election safety |
| `commit-old-term` | 1 | leader completeness |
| `accept-stale-responses` | 19 | election safety |
| `apply-before-sync` | 38 | leader completeness |

`commit-old-term` is not a random schedule. A search of 4000 five-node seeds with the bug on found no safety violation, and neither did later searches that sent one log entry per message and delayed delivery past an election timeout. The leader's no-op and the following heartbeats close the window before a server with the conflicting entry can be elected. The canary runs the paper's Figure 8 on five nodes instead. Seed 1 is that schedule. Reproduce it with:

```text
faultline sim --seed 1 --bug commit-old-term --trace out.json
```

The other three use the random scheduler. Reproduce one with `--seed` set to the number above and `--bug` set to the name. The test prints the seed as it finds it.

## Linearizability

`internal/check` is a Wing and Gong search with per-key partitioning. `TestKnownHistories` includes histories that are legal and histories that are not. `TestAgreesWithPorcupine` runs both checkers on random histories. A search that hits its step budget is reported as undecided, and the simulator treats that as a failure.

## A real cluster

`TestLeaderLossKeepsAcknowledgedWrites` starts three processes on `127.0.0.1` ports chosen by the OS, writes through the client, stops the leader, and reads the keys back from whoever wins the next election. A write that returned success is still there. `TestFollowerRestartReplaysSnapshot` stops a follower, compacts the log on the leader, and checks that the follower catches up from a snapshot after it restarts.

## Fuzzing

`FuzzDecode` and `FuzzOpenRawFiles` throw arbitrary bytes at the log. `FuzzDecodeMessage` and `FuzzReadFrame` do the same for the wire format. `go test` runs the seed corpus. A longer run is `go test -fuzz FuzzDecode -fuzztime 10s ./internal/wal/`.
