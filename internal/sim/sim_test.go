package sim

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"testing"
)

func seedsFromEnv(t *testing.T, def int) int {
	t.Helper()
	if v := os.Getenv("FAULTLINE_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			t.Fatalf("FAULTLINE_SEEDS=%q", v)
		}
		return n
	}
	if testing.Short() {
		return def / 4
	}
	return def
}

func TestSameSeedSameRun(t *testing.T) {
	for _, seed := range []uint64{1, 7, 42} {
		a, ta := Run(Config{Seed: seed, Trace: true})
		b, tb := Run(Config{Seed: seed, Trace: true})
		if a.Fingerprint != b.Fingerprint || len(ta.Events) != len(tb.Events) {
			t.Fatalf("seed %d: %s/%d vs %s/%d", seed, a.Fingerprint, len(ta.Events), b.Fingerprint, len(tb.Events))
		}
		c, _ := Run(Config{Seed: seed})
		if c.Fingerprint != a.Fingerprint {
			t.Fatalf("seed %d: tracing changed the run", seed)
		}
	}
	x, _ := Run(Config{Seed: 1})
	y, _ := Run(Config{Seed: 2})
	if x.Fingerprint == y.Fingerprint {
		t.Fatal("different seeds produced the same run")
	}
}

func TestSeeds(t *testing.T) {
	n := seedsFromEnv(t, 200)
	var ops, crashes, parts, leaders int
	for seed := uint64(1); seed <= uint64(n); seed++ {
		sum, _ := Run(Config{Seed: seed})
		if !sum.OK {
			t.Fatalf("seed %d failed: %v\nreproduce: faultline sim --seed %d --trace out.json", seed, sum.Violation, seed)
		}
		ops += sum.Ops
		crashes += sum.Crashes
		parts += sum.Partitions
		leaders += sum.Leaders
	}
	t.Logf("%d seeds: %d client ops, %d crashes, %d partitions, %d leader terms", n, ops, crashes, parts, leaders)
	if ops == 0 || crashes == 0 || parts == 0 {
		t.Fatal("the fault mix did not exercise anything")
	}
}

// firstCanarySeed returns the smallest seed in 1..limit whose run violates
// an invariant with bugs enabled.
func firstCanarySeed(c Canary, limit int) (uint64, *Summary) {
	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	var mu sync.Mutex
	next := uint64(1)
	var best uint64
	var found *Summary
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				if found != nil && next > best {
					mu.Unlock()
					return
				}
				if next > uint64(limit) {
					mu.Unlock()
					return
				}
				seed := next
				next++
				mu.Unlock()
				sum, _ := Run(Config{
					Seed: seed, Bugs: c.Bugs, Nodes: c.Nodes,
					MaxMsg: c.MaxMsg, MaxDelay: c.MaxDelay, Drop: c.Drop,
					Scenario: c.Scenario,
				})
				if sum.OK {
					continue
				}
				mu.Lock()
				if found == nil || seed < best {
					best = seed
					found = sum
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return best, found
}

func TestCanariesAreFound(t *testing.T) {
	limit := 400
	if testing.Short() {
		limit = 80
	}
	if v := os.Getenv("FAULTLINE_CANARY_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			t.Fatalf("FAULTLINE_CANARY_SEEDS=%q", v)
		}
		limit = n
	}
	for _, c := range Canaries {
		t.Run(c.Name, func(t *testing.T) {
			seed, sum := firstCanarySeed(c, limit)
			if sum == nil {
				t.Fatalf("%s not detected in %d seeds", c.Name, limit)
			}
			clean, _ := Run(Config{
				Seed: seed, Nodes: c.Nodes, MaxMsg: c.MaxMsg, MaxDelay: c.MaxDelay, Drop: c.Drop,
				Scenario: c.Scenario,
			})
			if !clean.OK {
				t.Fatalf("seed %d fails without %s: %v", seed, c.Name, clean.Violation)
			}
			extra := ""
			if c.Nodes > 0 {
				extra = fmt.Sprintf(" (%d nodes)", c.Nodes)
			}
			t.Logf("found %s at seed %d%s: %s", c.Name, seed, extra, sum.Violation.Check)
		})
	}
}
