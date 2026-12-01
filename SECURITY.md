# Security

faultline has no authentication and no encryption. Any client that can open a TCP connection to a replica can read and write every key. Peers trust each other completely: a process that speaks the Raft protocol is assumed to follow it. This is the usual non-Byzantine model from the Raft paper, and it is not a secure deployment by itself.

## What to do with that

- Bind replicas to `127.0.0.1` unless you are deliberately on a network you control. `scripts/cluster.ps1` does this.
- Do not put a replica on a public address. There is no TLS, no password, and no request signing.
- The data directory holds every value in the clear, in the log and in the snapshot. Treat it like the database it is.
- A checksum on a frame or a log record detects corruption and torn writes. It does not detect a peer that is lying.

## Reporting

This is a learning project. If you find a safety bug in the Raft implementation (a committed write lost, two leaders in one term, a linearizability failure on a seed), open a GitHub issue with the seed and the `faultline sim` command that reproduces it. Please do not open a public issue for a missing authentication layer; that absence is intentional at this version and is listed under [Not planned](README.md#roadmap).
