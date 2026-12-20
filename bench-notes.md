# Postgres queue baseline

Commit: `625fc89c59fbd908801a4f7a1908b08e31216bf1`

## Verdict

The Postgres queue at commit `625fc89c59fbd908801a4f7a1908b08e31216bf1` meets the benchmarking targets in `decisions.md` by a huge margin on this laptop.

Worst heavy-run p95 was 23.04 ms for enqueue, 21.18 ms for dequeue, and 15.57 ms for ack. The target line is 100 ms. The five-run ranges do not cross it. Every measured run had duplicates 0, missing 0, and errors 0.

The queue service source matches that commit. The latency fields in `LoadHarness` and `scripts/bench.sh` were uncommitted local changes when these runs were taken. They time the same enqueue, dequeue, and ack calls. They do not change `PostgresQueueService`.

This is the code as it ran for the baseline. Hikari pool 16, Postgres 19 in Docker, `synchronous_commit=on`, `fsync=on`, reaper left on. Nothing was retuned.

## What the number is

Each reported run is the second pass inside one fresh JVM. The first pass is the same workload and is printed as `phase=warmup`. The median uses only `phase=measured`.

Wall time starts when the workers are released and stops when the last worker finishes. Queue creation and the warmup pass are outside that clock.

Latency is nearest-rank. For a sorted list of call times, the index is `ceil(percentile / 100 * count) - 1`. `dequeue*` includes empty polls. `claim*` is only dequeues that returned a message.

## Matrix

Five fresh JVMs per cell. Pool 16. Deadline cap 180 s. No run timed out. Every measured run had errors 0, duplicates 0, missing 0, `remainingMessages=0`, `deadLetters=0`.

| Cell | Work | Ack/s median | Ack/s range | Enqueue p95 | Dequeue p95 | Ack p95 |
| --- | --- | --- | --- | --- | --- | --- |
| Light, 4 producers, 4 consumers, 20 msgs, 2 queues | 80 | 874 | 664 to 979 | 4.14 ms, 3.22 to 5.87 | 4.64 ms, 3.94 to 6.38 | 2.03 ms, 1.54 to 4.98 |
| Medium, 8 / 8 / 200 / 2 | 1600 | 1695 | 1594 to 1736 | 3.01 ms, 2.77 to 3.06 | 4.59 ms, 4.34 to 5.13 | 2.61 ms, 2.49 to 2.85 |
| Heavy, 16 / 16 / 500 / 4 | 8000 | 1984 | 1274 to 2032 | 18.57 ms, 17.13 to 23.04 | 11.63 ms, 11.51 to 21.18 | 10.63 ms, 9.75 to 15.57 |

Heavy p50 medians: enqueue 2.47 ms, dequeue 3.66 ms, ack 2.06 ms. Heavy p99 medians: enqueue 31.12 ms, dequeue 23.96 ms, ack 23.17 ms. The worst heavy p99 in the five runs is 45.59 ms enqueue.

Heavy ack/s moved from 1274 to 2032. That spread is real. Run 1 was the slow one. p95 on that same run was still 18.31 / 21.18 / 15.57 ms. The rate is only stable within a few hundred per second. The p95 comparison to 100 ms is stable.

Command:

```
scripts/bench.sh --repeat 5 4 4 20 2
scripts/bench.sh --repeat 5 8 8 200 2
scripts/bench.sh --repeat 5 16 16 500 4
```

Logs, each stamped with commit `625fc89c59fbd908801a4f7a1908b08e31216bf1`:

- `bench-runs/20261220-121858-p4-c4-n20-q2-pool16.log`
- `bench-runs/20261220-121909-p8-c8-n200-q2-pool16.log`
- `bench-runs/20261220-121929-p16-c16-n500-q4-pool16.log`

Limiter diagnostic logs, same commit stamp, not part of the five-run median:

- `bench-runs/20261220-121600-p16-c16-n500-q4-pool16.log`
- `bench-runs/20261220-121753-p16-c16-n500-q4-pool32.log`
- `bench-runs/20261220-121807-p16-c16-n500-q4-pool64.log`

## Limiter

Two different limits, both measured on runs that are not part of the five above.

p95 tail at pool 16 with 32 workers waits on the connection pool. One heavy diagnostic at pool 16 had enqueue p95 19.38 ms and 1812 ack/s. The same workload at pool 32 had enqueue p95 6.10 ms and 1778 ack/s. The tail dropped. Throughput did not rise. There are 32 workers and 16 connections in the shipped heavy cell, so some workers wait to borrow a connection. That wait is inside `dataSource.getConnection()` before `PostgresQueueService` sends SQL.

Throughput does not double because each enqueue, dequeue, and ack calls `connection.commit()`. During the profiled heavy run, Postgres used about 2.5 to 3.5 cores, not 8. Backends were in `LWLock / WALWrite` (as many as 7 at one sample) and `IO / WalSync` (1). Data reads were 24 blocks across both passes. Buffer hits were about 5.6 million. A single autocommit insert on this same database, with no other load, was p50 0.28 ms and p95 0.44 ms over 200 inserts. One commit is cheap. Concurrent commits queue on WAL write.

A single pool 64 diagnostic reached 2435 ack/s and enqueue p95 4.55 ms. That is higher, and it is one run, so it is not a result to act on. It is not double the pool 16 rate.

Ruled out for the measured heavy pass:

- An application lock. `enqueue`, `dequeue`, and `acknowledge` do not take a Java lock around the SQL. Widening the pool cut the tail, which a single application lock would not do.
- The consumer poll loop. The heavy measured passes had a median of 84 empty dequeues out of 8084 calls. `claimP95` and `dequeueP95` match.
- Reading table pages from disk. 24 block reads against millions of buffer hits.
- Errors, lost rows, or skipped work. Acked count matched enqueued count. A direct query for run `cd55c75c-fb35-4575-bf4d-d8d70bf72da7` found 0 messages, 0 dead letters, and 4 queue rows.

## Machine

8 cores. Before the matrix, load average was 3.64, 2.70, 2.86. After the matrix it was 11.68, 5.12, 3.74, which is these runs. Earlier in the session the machine had about 91 MB free RAM and a large compressor. The matrix was not shrunk. The p95 ranges stayed far from 100 ms.

Postgres settings read before the runs: version 19.0, `synchronous_commit=on`, `fsync=on`, `full_page_writes=on`, `wal_sync_method=fdatasync`, `max_connections=100`, `shared_buffers=128MB`, `track_io_timing=off`.

## Harness shape

`LoadHarness` stays the one loop. A second copy would drift from the correctness path. Each worker keeps its own `long[]` of call times. Those arrays are merged and sorted after the workers join.

`scripts/bench.sh` is the command. It compiles, runs, and for `--repeat` prints median and range from `phase=measured` only.

The JUnit test still calls the one-pass `run` used for correctness. That line prints `poolSize=-1` and is not the baseline.
