# Benchmarks

These numbers are one run of `faultline bench` against the three-node cluster started by `scripts\cluster.ps1`. They are not a peak-throughput configuration. The script uses a 40ms Raft tick, so a committed write waits on a couple of ticks and a round trip to a majority.

## Machine

- AMD Ryzen 5 3500, 6 cores, 6 threads
- 32 GB RAM
- Windows, Go 1.25.1
- Three processes on `127.0.0.1`, ports 17471-17473, no other faultline load

## Command

```text
faultline bench --cluster 1=127.0.0.1:17471,2=127.0.0.1:17472,3=127.0.0.1:17473 --clients 8 --duration 5s --keys 32
```

The tool waits until one write has committed, then measures. Half the operations are reads. Each client has its own session.

## Result

```text
clients:     8
duration:    5s
keys:        32
reads:       50%
ok:          2031
errors:      0
throughput:  406 ops/s
latency:     p50 1.7ms  p99 87.4ms  max 96ms
```

406 operations per second, none failed. The median is well under one tick. The 99th percentile is a bit over two ticks, which is what a replication round trip costs at this setting. A shorter tick raises throughput and spends more CPU on heartbeats. This run did not try that.
