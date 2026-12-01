# Changelog

## 0.1.0 - 2026-12-01

First release.

- Raft state machine with Pre-Vote, conflict-index backtracking, the current-term commit rule, snapshots, and ReadIndex.
- Key-value state machine with client sessions so a retried write is applied once.
- Deterministic cluster simulator: delay, loss, duplication, reordering, symmetric and asymmetric partitions, crashes, torn disk writes, clock skew, and a linearizability check on the client history.
- Four injected bugs the simulator is expected to find.
- File-backed log, TCP replicas, and a command line for serving, reading, writing, simulating, and viewing a trace.
