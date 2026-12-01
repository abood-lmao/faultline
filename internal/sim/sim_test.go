package sim

import (
	"os"
	"strconv"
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
