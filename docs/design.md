# Design

faultline is a replicated key-value store. The part that decides what is committed is a Raft implementation with no threads, no clock, and no disk of its own. A simulator and a normal network server both drive that same code. This document is the map of that code: what each piece is for, which part of the Raft paper it follows, and which guarantees the tests actually check.

The two references cited below are:

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, the Raft paper. Section numbers below are from that paper.
- Diego Ongaro, *Consensus: Bridging Theory and Practice* (Stanford dissertation, 2014). This is where Pre-Vote, ReadIndex, and the check-quorum rule are specified. The paper only sketches them.

## Contents

- [The boundary](#the-boundary)
- [Terms, roles, and time](#terms-roles-and-time)
- [Elections and Pre-Vote](#elections-and-pre-vote)
- [Log replication](#log-replication)
- [When an entry is committed](#when-an-entry-is-committed)
- [Persistence](#persistence)
- [Snapshots](#snapshots)
- [Linearizable reads](#linearizable-reads)
- [The key-value machine](#the-key-value-machine)
- [The simulator](#the-simulator)
- [The linearizability checker](#the-linearizability-checker)
- [A real process](#a-real-process)
- [What is left out](#what-is-left-out)

## The boundary

`internal/raft` is a deterministic state machine. The caller gives it one input at a time, either `Tick` or `Step` (or `Propose`, `ReadIndex`, `Compact`), and receives a `Ready` value describing what must happen next:

- hard state (term, vote, commit index) to write, if it changed
- log entries to append, or a suffix to truncate
- a snapshot to save or to install into the state machine
- messages that are safe to send only after those writes
- committed entries to apply
- read indexes that a quorum has confirmed

`Advance` drops that output. Nothing inside the package starts a goroutine, reads a clock, or touches a file. `math/rand` is not used; the only randomness is `Config.Rand`, and both the simulator and the server pass a generator they own. Given the same inputs, including the same draws from that generator, two runs produce the same outputs. That is what makes a seed in the simulator mean something: the network and the disk are fake, but the Raft code is the real one.

The caller is responsible for the order Raft requires. `internal/node` is that caller. It writes the log, syncs it, and only then returns the messages. It applies committed entries after the write. The simulator and `internal/server` both sit outside `node` and only move bytes.

## Terms, roles, and time

A server is a follower, a candidate, or a leader (paper §5.1). faultline adds a fourth role, pre-candidate, for the Pre-Vote phase described below. Time is a count of `Tick` calls. There is no millisecond value inside the state machine.

Two parameters set the pace, both in ticks:

- `HeartbeatTick`, how often a leader sends AppendEntries
- `ElectionTick`, the base of a follower's election timeout

The paper (§5.2) requires election timeouts to be spread across a range, otherwise every follower times out together and elections split. On each new timeout the implementation draws

```text
electionTimeout = ElectionTick + rand.IntN(ElectionTick)
```

so the window is `[ElectionTick, 2*ElectionTick)`. `New` rejects a configuration where the heartbeat is not strictly shorter than the base election timeout. The usual setting is 2 and 10: a leader announces itself five times in a base election interval, which is the timing relationship in §5.6 (broadcast time much less than election timeout).

A leader that stops hearing from a quorum of the cluster steps down at the end of an election timeout and becomes a follower in the same term. That is the dissertation's check-quorum rule. Without it, a leader partitioned from the majority keeps accepting writes that can never commit, and clients wait on a server that is no longer able to lead. The step-down does not by itself start an election; the next timeout does, and only if that server still cannot see a leader.

## Elections and Pre-Vote

A follower that reaches its election timeout becomes a pre-candidate (§ dissertation 9.6) rather than incrementing its term immediately. It sends `MsgPreVote` to the other servers carrying the term it *would* use (`currentTerm + 1`) and the index and term of its last log entry. A grant means "I would vote for you." It does not record a vote and it does not change the recipient's term.

This matters when a server has been partitioned and its log is stale. In the paper's algorithm that server increments its term and asks for votes. Everyone who hears the request steps down, even though the stale server cannot win, because its log is not up to date (§5.4.1). The cluster spends an election disrupting a healthy leader. Pre-Vote asks first. A server that has heard from a leader within its election timeout refuses the pre-vote, and a server whose log is newer refuses it too. The stale server never becomes a candidate, and the leader's term does not move.

If a quorum of pre-votes arrives, the server starts a real election: term increments, it votes for itself, and that vote is part of the hard state that must be persisted before the `RequestVote` responses are sent. A server grants a real vote only when its own vote is still empty (or already for this candidate) and the candidate's log is at least as new as its own. "At least as new" is the paper's rule (§5.4.1): higher last term wins; equal terms compare length.

A single-node cluster skips the messages and becomes leader immediately. There is nobody else to ask.

Votes are tied to a term. A `RequestVote` response from an older term is rejected, and the candidate does not count it. The canary `accept-stale-responses` deletes that check on purpose; the simulator's job is to show that the check is load-bearing.

## Log replication

A new leader appends a no-op entry in its own term and then replicates (§5.4.2, and the note below on committing). Followers accept an `AppendEntries` when the term is current and the previous index and term match their log. On success they append the new entries, deleting a conflicting suffix first, and acknowledge the index of the last entry the RPC covered. On failure they return a hint instead of forcing the leader to walk backward one index at a time.

The paper (§5.3) says the leader decrements `nextIndex` by one and retries. That is correct and slow when a follower is missing a long stretch. The hint used here is the one from the dissertation's description of the same RPC: the term at the rejected index, and the first index that carries that term. The leader jumps `nextIndex` to just past the last entry it has in that term, or to the follower's hint if it has no such entry. A hint that does not move backward still steps one index down, so a rejected `prevIndex` cannot be sent again forever. `matchIndex` is a floor: the leader never probes below an index the follower has already acknowledged.

Three properties fall out of this, and the simulator checks them:

- **Log matching** (§5.3). If two logs have an entry with the same index and term, the logs are identical up to that point. The simulator compares every pair of live logs.
- **Leader completeness** (§5.4.3). A leader of term T has every entry committed in a term below T. The simulator checks this when a server first observes itself as leader of that term. An entry committed later, in a higher term, is not required: a paused candidate can discover that it won an old election only after the cluster has moved on.
- **Election safety** (§5.2). At most one leader per term. The simulator records who has claimed each term.

Entries applied to the state machine are also compared across servers. Two different commands at the same index are a state-machine-safety failure (§5.4.3), which is the property clients actually care about: every server that applies index *i* applies the same command.

## When an entry is committed

A leader commits an index once it is stored on a quorum of servers, with one extra condition from §5.4.2. The entry at that index must be from the leader's current term. Entries from older terms ride along: once a current-term entry commits, everything before it is committed too, because of log matching.

Figure 8 of the paper is the counter-example to the obvious rule "a majority of copies is enough." An entry from an old term can be on a majority and still be overwritten by a server that was elected without it, if a newer term occupied that index on some other majority. The no-op a leader appends on election is how a current-term entry comes into existence so the prefix can commit.

The canary `commit-old-term` commits on the count of copies alone. `TestFigure8Sequence` in `internal/raft` walks the paper's interleaving directly. The simulator is the version of the same check with a schedule nobody wrote by hand.

A follower sets its commit index to `min(leaderCommit, index of the last entry in this AppendEntries)`. It does not commit a local suffix the leader has not confirmed.

## Persistence

Figure 2 of the paper lists the state that must survive a crash: current term, who this server voted for, and the log. faultline also stores the commit index, so a restart does not have to rediscover a commit that a quorum had already covered.

`Ready.SaveState`, `Ready.Entries`, and `Ready.TruncateFrom` are the changes since the last `Advance`. `node.Flush` writes them to the log and syncs before it returns the messages. A vote response therefore cannot overtake the vote on disk, and an `AppendEntries` response cannot acknowledge an entry that a crash would lose. The canary `skip-persist-vote` grants the vote and leaves `votedFor` unset, which is the state a crash between the response and the disk write would leave behind. The canary `apply-before-sync` sends, applies, and answers the client before `fsync`. The write is in the file buffer. A crash drops it. Both are off unless a simulation asks for them. `faultline serve` has no flag that turns them on.

The log format is documented in `internal/wal`. Each record is a length, a CRC-32C of the body, a type byte, and the payload. `Open` stops at the first short or bad record and truncates there. Only an unsynced tail can look like that, and an unsynced tail was never acknowledged, so truncating it is safe. Snapshots are written to a temporary file, synced, and renamed over the previous snapshot. A crash in the middle leaves either the old snapshot or the new one, not a mixture. After a snapshot is durable, `Rewrite` replaces the log with the entries that follow it, so the file does not grow without bound.

## Snapshots

When a server has applied `SnapshotEvery` entries past its last snapshot, `node` asks Raft to compact. `Compact` refuses an index the state machine has not applied. The snapshot's term is the term of the log at that index, and its bytes are the key-value store, including client sessions.

A leader that needs to repair a follower whose `nextIndex` has fallen into the snapshot sends `InstallSnapshot` (paper §7) instead of `AppendEntries`. The follower installs it only when the snapshot is newer than its commit index and the index is not already in its log with the same term. Installing a snapshot resets the log to that prefix, saves the snapshot, and tells the caller to restore the state machine. A later `AppendEntries` fills in whatever follows.

`SnapshotEvery` of zero disables the mechanism. The simulator picks a value per seed, including zero, so both paths run.

## Linearizable reads

A client read has to see the latest committed write. Reading the local map of whoever answered last is not enough: a partitioned leader may be behind, and a follower may not know that it is.

`ReadIndex` (dissertation §6.4) works as follows. The caller, which must be the leader, records the read against its current commit index and sends a heartbeat. A response counts only if it acknowledges a heartbeat sent *after* the read was queued. The read is confirmed once a quorum has responded, which proves the leader is still the leader. The value is served only after the state machine has applied up to that index.

Two cases return without a round trip. A one-node cluster is a quorum of itself. And a leader that has not yet committed an entry from its own term queues the read until it has: until then its commit index can sit behind entries an older leader committed, and serving it would be a stale read. The no-op from the start of the term is what unblocks the queue.

There is an optional leader-lease path (`LeadLease`) that answers immediately while a quorum has been heard from inside the election timeout. It assumes clocks run at similar rates. The simulator skews tick rates, which breaks that assumption, so the default is off and the server does not enable it. The tests cover the lease separately, with an honest clock.

If the server stops being leader, queued reads are failed and the client retries. A read has no side effect, so retrying it is safe.

## The key-value machine

The state machine is a `map[string]string` plus one session per client (`internal/kv`). A command is a get, put, delete, or compare-and-swap. Compare-and-swap succeeds only when the key exists and holds the expected value.

Writes carry a client id and a sequence number (paper §8). The client uses one sequence number for every retry of the same call, and the next number for the next call. The state machine stores the last sequence it applied for that client and the result it produced. A repeat of that sequence returns the stored result and does not apply again. An older sequence is rejected. A get is not sequenced: it is served through ReadIndex, and applying it would not change the map.

Sessions are part of the snapshot. A retry that arrives after the original command has been compacted still receives the original result, because the session remembered it. The client does not have to know whether the first attempt committed.

The bytes in the log are JSON. Equal stores produce equal snapshots because `encoding/json` sorts map keys. That keeps the simulator deterministic across restarts and snapshots.

## The simulator

`internal/sim` runs a whole cluster in one goroutine. A virtual clock is an integer number of milliseconds. An event queue, ordered by time and then by insertion, is the only scheduler. The sources of nondeterminism are all draws from one `math/rand/v2` PCG seeded by `Config.Seed`:

- election timeouts inside each Raft instance, from a generator split off that seed
- per-node tick period, optionally skewed, which is the simulated clock skew
- message delay, with a heavier tail at `SlowRate`
- independent drop and duplication
- symmetric partitions (isolate one server, or cut the cluster) and asymmetric ones (a server can send and hear nothing back)
- pauses, which freeze a process without wiping its memory, so a stale leader keeps its role until it wakes
- delay storms, which hold messages long enough that a response from one term arrives during the next
- crashes, a whole-cluster power loss, and torn tails of unsynced disk writes

The disk is `internal/vfs.Mem`. A write is visible to the process immediately and durable only after `Sync`. `Crash` throws away everything past the last sync. With torn writes enabled it may keep a prefix of the unsynced tail and flip the last retained byte, which is the checksum's job to notice.

The swarm parameters (cluster size, client count, fault rates) are themselves a function of the seed, in `ParamsFor`. One fixed fault schedule would only ever exercise one corner. Varying it means some seeds mostly partition, some mostly crash, and some run almost clean. `Faultline sim --seed N` prints the parameters it used.

After `Duration` of virtual time the run enters a quiesce period: partitions heal, paused processes wake, drops and extra delays stop, and crashed nodes restart. Every client must complete an operation in that window. A seed that cannot is a liveness failure. Safety checks run during the whole run, not only at the end. The history of client calls is then handed to the linearizability checker.

Recording a trace hashes every event but does not change control flow. `TestSameSeedSameRun` checks that a seed produces the same hash with and without the trace, and that a different seed does not.

One message in a hundred is also copied and delivered a few hundred milliseconds late, so a response from an old term can arrive during a later one. A partition is held for at least half a second before the next fault is allowed to replace it. Crashes and pauses are short, so a server can return while one of those late messages is still in flight.

Four bugs can be switched on from `faultline sim --bug`. Three of them show up in an ordinary seeded run: a vote that is granted and not recorded, a response from an old term that is treated as current, and an acknowledgement that is sent before `fsync`. The fourth commits an old-term entry once a quorum of followers has it. A 4000-seed search on five-node clusters, and later searches that sent one entry per message and stretched delivery past an election timeout, produced no safety violation. The leader sends its no-op on the next append, and a heartbeat resets election timers, so the window in Figure 8 closes before a server holding the conflicting entry can be elected. That canary runs Figure 8 as a fixed schedule on the same node, log, and checker. The correct rule passes it. The bug does not.

## The linearizability checker

A history is linearizable when there is some total order of the operations that respects real-time (an operation that returned before another was called comes first) and that is legal for the data type. The search is the Wing and Gong algorithm, with the memoization Lowe described and that Porcupine uses. The implementation lives in `internal/check` and does not import Porcupine. The test `TestAgreesWithPorcupine` runs both on random histories.

Keys do not interact, so a history splits into one history per key (P-compositionality). Each piece is a small search instead of one search over the whole history. A cache of `(which operations are already linearized, the resulting value of the key)` cuts off states that have been seen. Unknown operations, the ones a client sent and never got an answer for, may sit anywhere after their call or be absent. Their output is ignored. A get that timed out is dropped from the history entirely: it has no effect and no observation.

The search has a step budget. Hitting it is reported as undecided rather than as success. The simulator treats undecided as a failure, so a budget problem cannot hide a bug. Histories from a normal run finish well under the budget. `TestKnownHistories` includes histories that are legal and histories that are not, including ones where the illegal step is easy to miss by eye.

## A real process

`internal/server` is the same `node` on a TCP socket. One goroutine owns the Raft instance. It ticks on a wall-clock timer, takes inbound messages from a channel, and takes client calls from another. Peers are written by one goroutine each. The messages it writes are the ones `Flush` returned, which means the log sync has already happened.

Frames are defined in `internal/wire`: the four bytes `FL01`, a little-endian length, a CRC-32C of the body, and the body. The first body byte says whether this is a Raft message or a client call. A short read or a bad checksum closes the connection. Lengths are capped so a corrupt header cannot force a large allocation. Fuzz tests throw arbitrary bytes at the decoder and at the log decoder.

Clients (`internal/client`) try replicas until the deadline. A write keeps its sequence number across those tries. A response that says "not the leader" updates which address is tried first. There is no authentication. The [security notes](../SECURITY.md) are blunt about what that means.

The command line is a thin wrapper: `serve` builds a server, the data commands build a client, `sim` calls `sim.Run`, and `viz` embeds the trace in the viewer and serves it.

## What is left out

Membership changes (paper §6, both the single-server and joint-consensus versions) are not implemented. The set of ids is fixed when a process starts, and every server is given the same set. Log compaction is there; configuration changes are not. Leadership transfer, pipelining of appends beyond a single batch, and a learner role are also absent. The [roadmap](../README.md#roadmap) says which of those are intended and which are not.
