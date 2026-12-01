// Command faultline is a Raft key-value store and its simulator.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "0.1.0"

const usage = `faultline: a Raft key-value store, tested by breaking it on purpose.

Usage:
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

Run "faultline COMMAND -h" for the flags of one command.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "serve":
		return runServe(rest, stdout, stderr)
	case "get", "put", "delete", "cas", "status":
		return runKV(cmd, rest, stdout, stderr)
	case "bench":
		return runBench(rest, stdout, stderr)
	case "sim":
		return runSim(rest, stdout, stderr)
	case "viz":
		return runViz(rest, stdout, stderr)
	case "version", "--version", "-v":
		fmt.Fprintf(stdout, "faultline %s\n", version)
		return 0
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	default:
		fmt.Fprintf(stderr, "faultline: unknown command %q\n\n%s", cmd, usage)
		return 2
	}
}

// parseFlags parses args. The bool is false when the process should exit
// with the returned code (help, or a bad flag).
func parseFlags(fs *flag.FlagSet, args []string) (int, bool) {
	// The standard flag parser stops at the first non-flag, so
	// "viz trace.json --out page.html" would ignore --out. Move bare
	// arguments to the end and let flags appear on either side.
	if err := fs.Parse(reorderArgs(fs, args)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, false
		}
		return 2, false
	}
	return 0, true
}

func reorderArgs(fs *flag.FlagSet, args []string) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(a, "-") || a == "-" {
			pos = append(pos, a)
			continue
		}
		flags = append(flags, a)
		name, _, hasValue := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if hasValue || isBoolFlag(fs.Lookup(name)) {
			continue
		}
		if i+1 < len(args) {
			i++
			flags = append(flags, args[i])
		}
	}
	return append(flags, pos...)
}

func isBoolFlag(f *flag.Flag) bool {
	if f == nil {
		return false
	}
	bf, ok := f.Value.(interface{ IsBoolFlag() bool })
	return ok && bf.IsBoolFlag()
}
