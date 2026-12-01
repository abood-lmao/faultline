package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/abood-lmao/faultline/internal/sim"
)

func parseSeeds(seed uint64, seeds string) (from, to uint64, err error) {
	if seeds == "" {
		return seed, seed, nil
	}
	a, b, ok := strings.Cut(seeds, "-")
	if !ok {
		b = a
	}
	from, err1 := strconv.ParseUint(a, 10, 64)
	to, err2 := strconv.ParseUint(b, 10, 64)
	if err1 != nil || err2 != nil || to < from {
		return 0, 0, fmt.Errorf("--seeds wants A-B with A <= B, got %q", seeds)
	}
	return from, to, nil
}

func runSim(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sim", flag.ContinueOnError)
	fs.SetOutput(stderr)
	seed := fs.Uint64("seed", 1, "seed to run")
	seeds := fs.String("seeds", "", "inclusive seed range A-B; overrides --seed")
	budget := fs.Duration("budget", 0, "stop starting new seeds after this much wall time (0 = no limit)")
	duration := fs.Duration("duration", 10*time.Second, "virtual time with faults injected, per seed")
	quiesce := fs.Duration("quiesce", 3*time.Second, "virtual time after faults stop, for the liveness check")
	nodes := fs.Int("nodes", 0, "cluster size (0 = chosen by the seed: 3 or 5)")
	bug := fs.String("bug", "none", "inject a canary bug: "+canaryNames())
	trace := fs.String("trace", "", "write a JSON trace of the run to this file (single seed only)")
	workers := fs.Int("workers", runtime.GOMAXPROCS(0), "seeds to run in parallel")
	keepGoing := fs.Bool("keep-going", false, "with --seeds, run every seed instead of stopping at the first failure")
	jsonOut := fs.Bool("json", false, "print one JSON summary per seed")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "sim: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	canary, err := sim.CanaryByName(*bug)
	if err != nil {
		fmt.Fprintln(stderr, "sim:", err)
		return 2
	}
	from, to, err := parseSeeds(*seed, *seeds)
	if err != nil {
		fmt.Fprintln(stderr, "sim:", err)
		return 2
	}
	if *trace != "" && from != to {
		fmt.Fprintln(stderr, "sim: --trace needs a single seed")
		return 2
	}
	cfg := sim.Config{
		Duration: duration.Milliseconds(),
		Quiesce:  quiesce.Milliseconds(),
		Nodes:    *nodes,
		Bugs:     canary.Bugs,
		BugName:  canary.Name,
		Trace:    *trace != "",
		MaxMsg:   canary.MaxMsg,
		MaxDelay: canary.MaxDelay,
		Drop:     canary.Drop,
		Scenario: canary.Scenario,
	}
	if cfg.Nodes == 0 {
		cfg.Nodes = canary.Nodes
	}

	if from == to {
		cfg.Seed = from
		start := time.Now()
		sum, tr := sim.Run(cfg)
		if *trace != "" {
			if err := writeJSON(*trace, tr); err != nil {
				fmt.Fprintln(stderr, "sim:", err)
				return 1
			}
		}
		if *jsonOut {
			json.NewEncoder(stdout).Encode(sum)
		} else {
			printSummary(stdout, sum, time.Since(start))
			if *trace != "" {
				fmt.Fprintf(stdout, "trace:       %s (view with: faultline viz %s)\n", *trace, *trace)
			}
		}
		if !sum.OK {
			return 1
		}
		return 0
	}

	start := time.Now()
	res := runRange(cfg, from, to, max(*workers, 1), *budget, *keepGoing)
	failed := 0
	for _, s := range res {
		if *jsonOut {
			json.NewEncoder(stdout).Encode(s)
		}
		if !s.OK {
			failed++
			if !*jsonOut {
				fmt.Fprintf(stdout, "seed %d: FAIL %v\n", s.Seed, s.Violation)
			}
		}
	}
	if !*jsonOut {
		fmt.Fprintf(stdout, "ran %d seeds (%d-%d) in %s: %d failed\n",
			len(res), from, from+uint64(len(res))-1, time.Since(start).Round(time.Millisecond), failed)
		if failed > 0 {
			for _, s := range res {
				if !s.OK {
					fmt.Fprintf(stdout, "first failing seed: %d\nreproduce: faultline sim --seed %d --bug %s --trace out.json\n",
						s.Seed, s.Seed, canary.Name)
					break
				}
			}
		}
	}
	if failed > 0 {
		return 1
	}
	return 0
}

// runRange runs seeds in parallel and returns a gap-free prefix of results
// in seed order, stopping after the first failure unless keepGoing.
func runRange(cfg sim.Config, from, to uint64, workers int, budget time.Duration, keepGoing bool) []*sim.Summary {
	deadline := time.Time{}
	if budget > 0 {
		deadline = time.Now().Add(budget)
	}
	var (
		mu       sync.Mutex
		next     = from
		results  = map[uint64]*sim.Summary{}
		stopAt   = to
		finished sync.WaitGroup
	)
	for w := 0; w < workers; w++ {
		finished.Add(1)
		go func() {
			defer finished.Done()
			for {
				mu.Lock()
				if next > stopAt || (!deadline.IsZero() && time.Now().After(deadline)) {
					mu.Unlock()
					return
				}
				seed := next
				next++
				mu.Unlock()

				c := cfg
				c.Seed = seed
				sum, _ := sim.Run(c)

				mu.Lock()
				results[seed] = sum
				if !sum.OK && !keepGoing && seed < stopAt {
					stopAt = seed
				}
				mu.Unlock()
			}
		}()
	}
	finished.Wait()
	var out []*sim.Summary
	for s := from; s <= to; s++ {
		r, ok := results[s]
		if !ok {
			break
		}
		out = append(out, r)
		if !r.OK && !keepGoing {
			break
		}
	}
	return out
}

func printSummary(w io.Writer, s *sim.Summary, took time.Duration) {
	p := s.Params
	status := "ok"
	if !s.OK {
		status = "FAIL"
	}
	fmt.Fprintf(w, "seed:        %d\n", s.Seed)
	fmt.Fprintf(w, "result:      %s\n", status)
	if s.Violation != nil {
		fmt.Fprintf(w, "violation:   %s at t=%dms\n", s.Violation.Check, s.Violation.T)
		for _, line := range strings.Split(s.Violation.Detail, "\n") {
			fmt.Fprintf(w, "             %s\n", line)
		}
	}
	fmt.Fprintf(w, "fingerprint: %s\n", s.Fingerprint)
	fmt.Fprintf(w, "cluster:     %d nodes, %d clients, %d keys\n", p.Nodes, p.Clients, p.Keys)
	fmt.Fprintf(w, "network:     drop=%.2f dup=%.2f delay<=%dms slow=%.2f skew=%.1f\n",
		p.DropRate, p.DupRate, p.MaxDelay, p.SlowRate, p.ClockSkew)
	fmt.Fprintf(w, "faults:      every~%dms partitions=%v crashes=%v pauses=%v storms=%v power-loss=%v torn-writes=%v\n",
		p.FaultEvery, p.Partitions, p.Crashes, p.Pauses, p.Storms, p.PowerLoss, p.TornWrites)
	fmt.Fprintf(w, "activity:    %d events, %d messages (%d lost), %d crashes, %d pauses, %d storms, %d partitions, %d torn bytes\n",
		s.Events, s.Messages, s.Dropped, s.Crashes, s.Pauses, s.Storms, s.Partitions, s.TornBytes)
	fmt.Fprintf(w, "outcome:     %d ops checked (%d unknown), %d leader terms, commit index %d\n",
		s.Ops, s.Unknown, s.Leaders, s.Commit)
	fmt.Fprintf(w, "wall time:   %s\n", took.Round(time.Millisecond))
}

func canaryNames() string {
	names := []string{"none"}
	for _, c := range sim.Canaries {
		names = append(names, c.Name)
	}
	return strings.Join(names, ", ")
}

func writeJSON(path string, v any) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	if err := enc.Encode(v); err != nil {
		f.Close()
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}
