# Contributing

Bug reports are welcome, especially ones that come with a seed. `faultline sim --seed N --trace out.json` reruns that seed, and `faultline viz out.json` shows it.

## Building

Go 1.25 or newer. No cgo is required to build or to run the tests that do not use the race detector. The race detector needs cgo, which on Windows means a gcc that `go test -race` can find.

```sh
go build -trimpath -o bin/faultline ./cmd/faultline
go test ./...
go test -race ./...
go vet ./...
go run honnef.co/go/tools/cmd/staticcheck@latest ./...
```

On Windows, without make:

```powershell
.\scripts\build.ps1
.\scripts\test.ps1
.\scripts\lint.ps1
```

`make build`, `make test`, `make race`, `make vet`, and `make staticcheck` run the same commands.

## Tests that take longer

`TestSeeds` runs 200 seeds by default, 50 with `-short`. `FAULTLINE_SEEDS` overrides that. The canary test searches the first 400 seeds for each injected bug, 80 with `-short`. `FAULTLINE_CANARY_SEEDS` overrides that. A larger number is a stronger run, not a different test.

## Changing the Raft code

`internal/raft` must stay free of goroutines, clocks, and IO. Randomness comes from `Config.Rand` only. If you add a message field, update `internal/wire` in the same change and keep the decoder rejecting truncated input. A new safety property belongs in the simulator's checks, with a sentence in `docs/design.md` naming the paper section it comes from.

The canaries in `internal/sim/canary.go` stay. A change that makes a canary invisible to the simulator is a regression even if the unit tests pass.

## Commit messages

One subject line, in the imperative, describing the change. A second paragraph if the reason is not obvious from the diff. Do not add trailers.
