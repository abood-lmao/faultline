package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/abood-lmao/faultline/internal/client"
)

func runBench(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cluster := fs.String("cluster", "", "replicas as ID=HOST:PORT")
	clients := fs.Int("clients", 8, "concurrent clients")
	duration := fs.Duration("duration", 5*time.Second, "measured interval, after the first successful write")
	keys := fs.Int("keys", 16, "key space; each client writes bench-<id>-<n>")
	reads := fs.Int("reads", 50, "percent of operations that are reads")
	timeout := fs.Duration("timeout", 2*time.Second, "per-operation retry budget")
	jsonOut := fs.Bool("json", false, "print the report as JSON")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "bench: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if *clients < 1 || *keys < 1 || *reads < 0 || *reads > 100 || *duration <= 0 {
		fmt.Fprintln(stderr, "bench: need clients >= 1, keys >= 1, 0 <= reads <= 100, duration > 0")
		return 2
	}
	base, err := client.Parse(*cluster)
	if err != nil {
		fmt.Fprintln(stderr, "bench:", err)
		return 2
	}

	// One throwaway client waits until a write commits, so the timed section
	// does not include the first election.
	warmup, err := client.Parse(base.Spec())
	if err != nil {
		fmt.Fprintln(stderr, "bench:", err)
		return 1
	}
	warmup.Timeout = 15 * time.Second
	wctx, cancelWarm := context.WithTimeout(context.Background(), 15*time.Second)
	err = warmup.Put(wctx, "bench-warmup", "1")
	cancelWarm()
	if err != nil {
		fmt.Fprintln(stderr, "bench: cluster did not accept a write:", err)
		return 1
	}

	var (
		okN   atomic.Int64
		errN  atomic.Int64
		mu    sync.Mutex
		lats  []time.Duration
		stop  = time.Now().Add(*duration)
		group sync.WaitGroup
	)
	record := func(d time.Duration) {
		mu.Lock()
		lats = append(lats, d)
		mu.Unlock()
	}
	for i := 0; i < *clients; i++ {
		group.Add(1)
		go func(i int) {
			defer group.Done()
			c, err := client.Parse(base.Spec())
			if err != nil {
				errN.Add(1)
				return
			}
			c.Timeout = *timeout
			n := 0
			for time.Now().Before(stop) {
				key := fmt.Sprintf("b%d-%d", i, n%*keys)
				n++
				read := (n % 100) < *reads
				ctx, cancel := context.WithTimeout(context.Background(), *timeout)
				start := time.Now()
				var opErr error
				if read {
					_, _, opErr = c.Get(ctx, key)
				} else {
					opErr = c.Put(ctx, key, fmt.Sprintf("v%d", n))
				}
				cancel()
				if opErr != nil {
					errN.Add(1)
					continue
				}
				okN.Add(1)
				record(time.Since(start))
			}
		}(i)
	}
	group.Wait()

	report := benchReport{
		Clients:  *clients,
		Duration: duration.Seconds(),
		Keys:     *keys,
		ReadPct:  *reads,
		OK:       okN.Load(),
		Errors:   errN.Load(),
	}
	if report.Duration > 0 {
		report.OpsPerSec = float64(report.OK) / report.Duration
	}
	slices.Sort(lats)
	report.P50 = percentile(lats, 0.50)
	report.P99 = percentile(lats, 0.99)
	if n := len(lats); n > 0 {
		report.Max = lats[n-1]
	}
	if *jsonOut {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(report); err != nil {
			fmt.Fprintln(stderr, "bench:", err)
			return 1
		}
		return 0
	}
	fmt.Fprintf(stdout, "clients:     %d\n", report.Clients)
	fmt.Fprintf(stdout, "duration:    %s\n", duration.Round(time.Millisecond))
	fmt.Fprintf(stdout, "keys:        %d\n", report.Keys)
	fmt.Fprintf(stdout, "reads:       %d%%\n", report.ReadPct)
	fmt.Fprintf(stdout, "ok:          %d\n", report.OK)
	fmt.Fprintf(stdout, "errors:      %d\n", report.Errors)
	fmt.Fprintf(stdout, "throughput:  %.0f ops/s\n", report.OpsPerSec)
	fmt.Fprintf(stdout, "latency:     p50 %s  p99 %s  max %s\n",
		report.P50.Round(100*time.Microsecond),
		report.P99.Round(100*time.Microsecond),
		report.Max.Round(100*time.Microsecond))
	return 0
}

type benchReport struct {
	Clients   int           `json:"clients"`
	Duration  float64       `json:"duration_s"`
	Keys      int           `json:"keys"`
	ReadPct   int           `json:"read_percent"`
	OK        int64         `json:"ok"`
	Errors    int64         `json:"errors"`
	OpsPerSec float64       `json:"ops_per_sec"`
	P50       time.Duration `json:"p50_ns"`
	P99       time.Duration `json:"p99_ns"`
	Max       time.Duration `json:"max_ns"`
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}
