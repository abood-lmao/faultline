# faultline

faultline is a key-value store replicated with Raft. The Raft code does not start goroutines, read a clock, or touch the disk. A simulator drives that same code from one seed: it delays, drops, duplicates, and reorders messages, partitions the network in one direction or both, crashes processes, and tears unsynced disk writes. After the run it checks the Raft safety properties and whether the client history is linearizable.

The store is small on purpose. Get, put, delete, and compare-and-swap are enough to show what the replication is doing, and a client id plus a sequence number makes a retried write apply once.

## Contents

- [Requirements](#requirements)
- [Build](#build)
- [Simulate](#simulate)
- [Three nodes on one machine](#three-nodes-on-one-machine)
- [Trace viewer](#trace-viewer)
- [Command line](#command-line)
- [Layout](#layout)
- [Security](#security)
- [Contributing](#contributing)
- [Roadmap](#roadmap)
- [License](#license)

## Requirements

- Go 1.25 or newer to build.
- Nothing else to run a built binary.
- The race detector needs cgo. On Windows that means a gcc on `PATH` (the CI workflow installs one). `go test ./...` does not.

## Build

```sh
go build -trimpath -o bin/faultline ./cmd/faultline
./bin/faultline version
```

On Windows, `.\scripts\build.ps1` writes `bin\faultline.exe`. `make build` does the same where `make` exists. Tests:

```sh
go test ./...
go test -race ./...
```

`scripts\test.ps1` and `make test` run the first. `scripts\lint.ps1` runs `go vet` and staticcheck.

## Simulate

One seed is one run. The same seed repeats bit for bit, including with a trace written out.

```sh
faultline sim --seed 7
faultline sim --seeds 1-50 --budget 30s
faultline sim --seed 6 --bug skip-persist-vote --trace out.json
```

`--budget` stops the range early. `--bug` turns on one of the injected mistakes. The output names the seed and the check that failed. `docs/testing.md` lists the seeds that fail today.

A trace is a JSON file. The viewer is one HTML page with that JSON embedded:

```sh
faultline viz out.json
faultline viz out.json --out page.html
```

With no `--out`, it listens on `127.0.0.1` and prints the URL. Ctrl+C stops it.

![Trace viewer at the moment a run violates election safety. Each node is a lane colored by role. A red line marks the failed check.](docs/screenshots/trace.png)

The lanes are follower, pre-candidate, candidate, and leader. Crashes, pauses, partitions, and in-flight messages are on the same timeline. The red mark is the first safety check that failed.

## Three nodes on one machine

`scripts\cluster.ps1` builds the binary if needed and starts three processes bound to `127.0.0.1:17471`, `:17472`, and `:17473`. Data and logs go in `.cluster\`. The script waits until a leader exists.

```powershell
.\scripts\cluster.ps1 start
```

The cluster string it prints is:

```text
1=127.0.0.1:17471,2=127.0.0.1:17472,3=127.0.0.1:17473
```

Write a key, read it back, and ask who the leader is. In PowerShell the cluster string is in `.cluster\spec`.

```powershell
$spec = Get-Content .cluster\spec
.\bin\faultline.exe put --cluster $spec k hello
.\bin\faultline.exe get --cluster $spec k
.\bin\faultline.exe cas --cluster $spec k hello hello-2
.\bin\faultline.exe status --cluster $spec
```

`status` prints one row per node. Stop the process whose role is `leader`. `.cluster\pids` is one pid per line, in node-id order. When node 3 is leader, that is the third pid:

```powershell
$pids = Get-Content .cluster\pids
Stop-Process -Id $pids[2]
.\bin\faultline.exe get --cluster $spec k
.\bin\faultline.exe put --cluster $spec k2 world
.\bin\faultline.exe get --cluster $spec k2
.\bin\faultline.exe status --cluster $spec
.\scripts\cluster.ps1 stop
```

Run that way, `get k` printed `hello`, `cas` printed `swapped`, and after node 3 was stopped `get k` printed `hello-2`. Node 2 was leader of term 2. `put k2 world` printed `ok` and `get k2` printed `world`. `docs/testing.md` describes the automated version of this, which uses ports chosen by the OS and checks every acknowledged write.

Compare-and-swap takes the old value and the new one:

```sh
faultline cas --cluster "$spec" k hello hello-2
```

It prints `swapped` or `unchanged`. Delete prints `deleted` or `absent`.

## Command line

```text
faultline serve   --id N --cluster ID=HOST:PORT,... --data DIR
faultline get     --cluster ... KEY
faultline put     --cluster ... KEY VALUE
faultline delete  --cluster ... KEY
faultline cas     --cluster ... KEY OLD NEW
faultline status  --cluster ...
faultline bench   --cluster ... [--clients N] [--duration D]
faultline sim     [--seed N | --seeds A-B] [--bug NAME] [--trace FILE]
faultline viz     TRACE.json [--addr HOST:PORT] [--out FILE.html]
faultline version
```

`serve` flags worth knowing: `--tick` (default 50ms), `--election-tick` (default 10), `--heartbeat-tick` (default 2), `--snapshot-every` (default 1024; 0 turns snapshots off). The address this process listens on is its own entry in `--cluster`.

`bench` waits until one write commits, then measures that many clients for `--duration`. The default mix is half reads. `--json` prints the same report as JSON. Numbers from one machine are in `docs/benchmarks.md`.

`sim --bug` accepts `none`, `skip-persist-vote`, `commit-old-term`, `accept-stale-responses`, and `apply-before-sync`. `serve` has no such flag.

## Layout

| Path | What it is |
| --- | --- |
| `internal/raft` | The state machine. No IO. |
| `internal/node` | Persist, then apply, then hand messages back. |
| `internal/kv` | The map and client sessions. |
| `internal/wal`, `internal/vfs` | Checksummed log, snapshots, and the disk the simulator can crash. |
| `internal/sim` | Virtual clock, faults, safety checks. |
| `internal/check` | Linearizability. |
| `internal/server`, `internal/wire`, `internal/client` | TCP, framing, and the command-line client. |
| `docs/design.md` | How the pieces follow the Raft paper. |

## Security

There is no authentication and no encryption. Anyone who can connect can read and write. Peers trust each other. Bind to localhost unless you mean otherwise. Details are in [SECURITY.md](SECURITY.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). A bug report that includes a seed is the useful kind.

## Roadmap

Planned, not in this version:

- Membership changes, joint consensus as in section 6 of the Raft paper. The set of ids is fixed at startup today.
- Leadership transfer, so a leader can hand off without waiting for an election timeout.

Not planned:

- Byzantine fault tolerance. The failure model is crashes, lost messages, and torn disk writes.
- Sharding or multiple Raft groups in one process.
- Encryption at rest, authentication, or TLS. See [Security](#security).
- A SQL interface.

## License

MIT. See [LICENSE](LICENSE).
