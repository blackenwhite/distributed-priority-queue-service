# Architecture Decisions — Keychain Distributed Priority Queue Service

All decisions below were settled during the design review (grill) phase before implementation.

## 1. Language & Build
- **Java 23** with **Maven**.
- Rationale: the repo already targets Java 23 (`pom.xml`), virtual threads are available for concurrency, and the standard library (`ConcurrentHashMap`, `LongAdder`, `PriorityQueue`) is sufficient. No new toolchain required.

## 2. API Style
- **Library API as the primary surface** (in-process Java interface + implementation), exercised directly by an in-process producer/consumer test harness.
- **Thin HTTP `/metrics` endpoint** returning **Prometheus text format** for observability/scraping.
- No gRPC. Rationale: gRPC adds protobuf/codegen/server setup that doesn't buy meaningful value here; the library API is simpler, fully thread-safe, and directly testable under concurrency. `/metrics` satisfies the metrics requirement without a second wire protocol.

## 3. Datastore
- **PostgreSQL**, run in Docker.
- Rationale: user choice over in-memory. Provides durability, transactions, and row-level locking (`SELECT ... FOR UPDATE SKIP LOCKED`) for dequeue contention.

## 4. Concurrency Model
- **Per-queue locking**: each queue guards its own ready structures, in-flight map, and DLQ with its own lock, so producers/consumers on different queues never contend.
- **`LongAdder`** for metrics counters/gauges (lock-free).
- **One background virtual-thread reaper** sweeping a deadline heap for visibility-timeout expiry.
- Since Postgres carries the real concurrency control, app-level per-queue locks are secondary (mostly for in-memory caches); enqueue/dequeue/ack run in a single DB transaction boundary.

## 5. Delivery & Retry Semantics
- **At-least-once delivery**.
- Dequeue marks a message **in-flight** with a visibility deadline.
- **Deadline-heap reaper** (background virtual thread) returns expired unacked messages to the ready state, increments the redelivery count, and moves messages exceeding the retry limit to the dead-letter queue.
- **Lazy TTL expiry**: TTL checked at dequeue/reap time, not eagerly.
- **Retry limit** is per-queue configurable (set at `Create Queue`); exceeding it → DLQ.
- Once acknowledged, the message is permanently removed.

## 6. Metrics & Observability
- HTTP endpoint **`/metrics`** in **Prometheus text format**.
- Per-queue:
  - **Gauges**: oldest message age (seconds), message count by priority (HIGH/MEDIUM/LOW), messages in flight.
  - **Counters**: enqueues, acknowledges, DLQ moves.
- Updates mostly **incremental** on mutation where cheap; oldest-age recomputed lazily.

## 7. Scalability
- **Single-instance MVP**.
- Scale-out story documented in README: **shard queues by name** across instances (each instance owns a shard, no shared state), rebalance on instance add/remove, per-instance metrics aggregated by a scraper.

## 8. Micro-decisions (implementation detail, no architecture impact)
- **Message ID**: UUID.
- **Visibility timeout**: per-queue configurable (from `Create Queue`); no per-message override.
- **DLQ shape**: separate `dead_letters` table per queue (or partitioned flag) so DLQ metrics are cheap and accurate.
- **Transaction boundary**: enqueue/dequeue/ack each run in a single Postgres transaction.

## Deliverables (per TASK.md)
1. Working implementation — thread-safe queue service.
2. Data model / internal design — clean structures with sensible concurrency controls.
3. Tests — concurrency tests, edge-case coverage (timeout expiry, DLQ overflow, priority ordering, priority inversion), clear testing methodology.
4. README — key decisions, trade-offs, scalability story, what you'd do with more time.
5. Producer/consumer stubs — test harness demonstrating enqueue → dequeue → ack under concurrency.

## 9. Bounded lazy TTL deletion
- **Bounded cleanup on `dequeue`**: `dequeue` deletes at most `LIMIT 100` expired ready rows per transaction (`FOR UPDATE SKIP LOCKED`), backed by a partial index `idx_messages_ttl_expiry` on `(queue_name, ttl_expiry ASC) WHERE in_flight = FALSE AND ttl_expiry IS NOT NULL`.
- **Rationale**: an unbounded `DELETE` on the `dequeue` path can stall a consumer transaction when thousands of rows expire at once, breaking the `p95 < 100ms` latency target in `Task.md`. Because the claim query filters `(ttl_expiry IS NULL OR ttl_expiry > now)`, `dequeue` never returns an expired message even when more than 100 expired rows remain.
- **To be discussed**: a hybrid approach that combines deleting up to `LIMIT 100` expired rows during `dequeue` with a background sweeper that deletes expired rows every 5 minutes, so idle queues with no active consumers still reclaim storage.

## 10. Reaper sweep interval

**Status: IMPLEMENTED**

- The reaper interval is a constructor argument on `PostgresQueueService`.
- Production default, used by `PostgresQueueService(DataSource)`, is 1 second.
- Tests that care about the background loop pass 200 milliseconds: `new PostgresQueueService(dataSource, Duration.ofMillis(200))`.
- A null, zero, or negative interval is rejected.
- **Why 1 second:** each sweep changes at most 100 in-flight rows (`LIMIT 100`). At 100 enqueues per second, the harsh case is that every message expires unacked, so about 100 rows become due per second. One sweep per second matches that rate. Most sweeps on a healthy service find nothing. After a deadline has passed, a message waits at most one extra second.
- **Left open, not built:** sleeping longer after an empty sweep, and a per-queue interval instead of one interval per service instance.


## 11. Test data cleanup (open)

- Integration tests create a unique queue name per case (`…-` + UUID) and leave rows in `queues`, `messages`, and `dead_letters`.
- That pile-up is test debris on the shared local Postgres, not production queue growth.
- **To do:** after the test suite (preferred) or by a later cleanup hook, reclaim that debris (e.g. `TRUNCATE dead_letters, messages, queues`) so local DB counts stay meaningful across many `mvn test` runs.


---

# Benchmarking


**Targets**

| Metric      | Target                                                 | Why                                                                               |
| ----------- | ------------------------------------------------------ | --------------------------------------------------------------------------------- |
| Correctness | duplicates = 0, missing = 0                            | Non-negotiable; Task evaluates this harder than speed                             |
| Enqueue p95 | &lt; 100ms                                             | Explicit in Task.md                                                               |
| Dequeue p95 | &lt; 100ms                                             | Explicit in Task.md                                                               |
| Ack p95     | &lt; 100ms (same bar)                                  | Not named, but same path class; keep it so ack doesn’t hide as a silent slow path |
| Workload    | e.g. 8p/8c, hundreds–low thousands of msgs, warm pool  | Enough concurrency to stress `SKIP LOCKED`, not laptop meltdown                   |
| Errors      | 0 timeouts / unexpected exceptions in the timed window | Bad latency from failures is fake                                                 |

**Result**

The Postgres queue at commit `625fc89c59fbd908801a4f7a1908b08e31216bf1` meets these targets by a huge margin on this laptop. The run proof is in `bench-notes.md` and `bench-runs/`.