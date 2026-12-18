# Spec — Keychain Distributed Priority Queue Service

Triage label: `ready-for-agent`

This spec synthesizes the settled design decisions in `decisions.md` and the requirements in `Task.md`. It is the authoritative work order for implementation. Domain vocabulary follows `decisions.md`/`Task.md` (queue, message, payload, priority HIGH/MEDIUM/LOW, message ID, enqueue, dequeue, acknowledge, in-flight, visibility timeout, visibility deadline, TTL, redelivery count, retry limit, dead-letter queue/DLQ, at-least-once delivery, reaper, lazy TTL expiry, per-queue locking, LongAdder metrics, shard-by-queue-name).

---

## Problem Statement

The user's team needs a distributed priority queue service that multiple backend services can use to enqueue and process work items. The system must handle concurrent producers and consumers, enforce priority ordering (HIGH before MEDIUM before LOW, FIFO within the same priority), guarantee at-least-once delivery, and expose operational metrics for observability and capacity planning.

Nothing exists yet beyond a Maven/Java 23 stub (`Main.java`), a `Task.md` requirements doc, and settled architecture decisions in `decisions.md`. The Queue Service component must be built from scratch: it owns queues, manages the full message lifecycle (enqueue → dequeue → in-flight → acknowledge-or-retry → DLQ), and exposes a `/metrics` endpoint in Prometheus text format.

## Solution

Build **Keychain**, a thread-safe Queue Service with:

- A **library API as the primary surface** (in-process Java interface + implementation), directly testable under concurrency by an in-process producer/consumer harness.
- A **thin HTTP `/metrics` endpoint** returning Prometheus text format for scraping.
- **PostgreSQL** (Docker) as the durable datastore, carrying real concurrency control via row-level locking (`SELECT ... FOR UPDATE SKIP LOCKED`) and single DB transactions per enqueue/dequeue/ack.
- **Per-queue locking** so producers/consumers on different queues never contend; app-level locks are secondary to Postgres (mostly guard in-memory caches).
- **One background virtual-thread reaper** sweeping a deadline heap for visibility-timeout expiry.
- **At-least-once delivery**: dequeue marks a message in-flight with a visibility deadline; the reaper returns expired unacked messages to ready state, increments redelivery count, and moves messages exceeding the per-queue retry limit to the dead-letter queue.
- **Lazy TTL expiry**: TTL checked at dequeue/reap time, not eagerly.
- **Metrics**: per-queue gauges (oldest message age seconds, message count by priority, messages in flight) and counters (enqueues, acknowledges, DLQ moves), mostly incremental.
- **Single-instance MVP** with a documented shard-by-queue-name scale-out story.

## User Stories

1. As an admin, I want to create a named queue with configurable settings (visibility timeout, retry limit) so that I can provision queues for different workloads.
2. As an admin, I want queue creation to be idempotent or clearly reject duplicate queue names so that setup is predictable.
3. As a producer, I want to enqueue a message with a payload and a priority (HIGH / MEDIUM / LOW) so that urgent work is processed first.
4. As a producer, I want to optionally supply a TTL for a message so that stale work expires instead of being processed forever.
5. As a producer, I want to receive a unique message ID when I enqueue so that I can track or acknowledge that specific message later.
6. As a producer, I want enqueue to be thread-safe so that many producers can submit to the same queue concurrently without data corruption.
7. As a consumer, I want to dequeue the highest-priority available message so that priority ordering is enforced.
8. As a consumer, I want messages of the same priority to be delivered in FIFO order so that same-priority work is fair.
9. As a consumer, I want a dequeued message to be marked "in flight" and hidden from other consumers until acknowledged or until the visibility timeout expires so that work is not processed twice simultaneously.
10. As a consumer, I want to acknowledge a message by ID so that it is permanently removed once processing succeeds.
11. As a consumer, I want acknowledge to be idempotent-safe (acknowledging an already-acknowledged or unknown message is a defined no-op/error, not a crash) so that retries are safe.
12. As a consumer, I want a message whose visibility timeout expires without an ack to return to the ready state for redelivery so that crashed consumers don't lose work (at-least-once delivery).
13. As an operator, I want the redelivery count tracked per message so that I can see how many times a message has been retried.
14. As an operator, I want a message that exceeds the per-queue retry limit to be moved to the dead-letter queue (DLQ) so that poison-pill messages don't block the queue forever.
15. As an operator, I want DLQ messages to be separately stored and countable so that DLQ metrics are cheap and accurate.
16. As a monitoring system, I want to scrape `/metrics` in Prometheus text format so that I can observe queue health and plan capacity.
17. As a monitoring system, I want per-queue gauges for oldest message age (seconds), message count by priority, and messages in flight so that I can detect backlog and stuck work.
18. As a monitoring system, I want per-queue counters for enqueues, acknowledges, and DLQ moves so that I can compute throughput and failure rates.
19. As a developer, I want the service to be completely thread-safe so that concurrent producers and consumers cannot corrupt queue state.
20. As a developer, I want a producer/consumer test harness that demonstrates enqueue → dequeue → ack under concurrency so that I can verify the system works.
21. As a reviewer, I want tests covering concurrency, timeout expiry, DLQ overflow, priority ordering, and priority inversion so that correctness is proven.
22. As an operator, I want a documented scalability story (shard queues by name across instances, no shared state) so that I know how to scale beyond a single instance.
23. As an operator, I want a documented durability story (what guarantees the implementation provides and what a production version would add) so that I understand the risk of message loss.
24. As an operator, I want a documented node-failure handling story so that I know what happens when one queue instance goes down.

## Implementation Decisions

- **Modules**: a `QueueService` interface plus implementation; message/domain model (message, payload, priority, TTL, redelivery count, visibility deadline); queue configuration (name, visibility timeout, retry limit); metrics registry (LongAdder counters/gauges); HTTP `/metrics` server; deadline-heap reaper (single background virtual thread); DLQ handling; Postgres schema (messages table, dead-letters table per queue); transaction boundary (one DB transaction per enqueue/dequeue/ack).
- **Language & build**: Java 23 + Maven (matches existing `pom.xml`); virtual threads available; standard library sufficient (`ConcurrentHashMap`, `LongAdder`, `PriorityQueue`). No new toolchain.
- **API style**: library API primary; thin HTTP `/metrics` in Prometheus text format; no gRPC.
- **Datastore**: PostgreSQL in Docker; durability, transactions, row-level locking for dequeue contention.
- **Concurrency**: per-queue locking; `LongAdder` for metrics; one virtual-thread reaper; enqueue/dequeue/ack each run in a single Postgres transaction boundary.
- **Delivery & retry**: at-least-once; dequeue marks in-flight with visibility deadline; deadline-heap reaper returns expired unacked messages to ready, increments redelivery count, moves over-limit messages to DLQ; lazy TTL expiry; retry limit per-queue configurable at queue creation; acknowledged messages permanently removed.
- **Metrics**: `/metrics` Prometheus text; per-queue gauges (oldest message age seconds, message count by HIGH/MEDIUM/LOW priority, messages in flight); per-queue counters (enqueues, acknowledges, DLQ moves); mostly incremental updates, oldest-age recomputed lazily.
- **Micro-decisions**: message ID = UUID; visibility timeout per-queue configurable (no per-message override); separate `dead_letters` table per queue; single DB transaction per enqueue/dequeue/ack.
- **Scalability**: single-instance MVP; scale-out via shard queues by name across instances (each instance owns a shard, no shared state), rebalance on instance add/remove, per-instance metrics aggregated by a scraper.

*(Exception: no prototype snippet exists yet to inline; the decision shapes above encode the interfaces precisely enough without file paths or code.)*

## Testing Decisions

- **What makes a good test**: assert only external behavior observable through the QueueService API (ordering of dequeues, visibility-timeout return-to-ready, DLQ moves, at-least-once redelivery counts, metrics values), never internal lock or map structure; tests must be deterministic under concurrency (use barriers/latches or await-style assertions, not sleeps where avoidable).
- **Modules tested**: `QueueService` implementation end-to-end (create queue, enqueue, dequeue, ack, metrics); reaper-driven timeout expiry; DLQ overflow path; concurrency under many producers and consumers.
- **Edge cases to cover**: timeout expiry (in-flight message returns to ready after visibility timeout), DLQ overflow (message over retry limit → DLQ and no longer dequeuable), priority ordering (HIGH before MEDIUM before LOW), priority inversion / FIFO within same priority, TTL expiry at dequeue/reap time, concurrent enqueue/dequeue without corruption, acknowledge removes message permanently.
- **Prior art**: none yet — this is the first implementation; tests will establish the methodology for the follow-up live walkthrough.

## Out of Scope

- Real producer/consumer services (simple test harness/integration tests suffice per Task.md).
- gRPC or any wire protocol beyond the library API and `/metrics`.
- A monitoring system itself (only surfacing queryable data points).
- Multi-instance runtime (single-instance MVP; scale-out is a README story only).
- Eager TTL expiry (lazy only).
- Per-message visibility timeout override (per-queue only).
- DLQ requeue / dead-letter consumption API (DLQ is a terminal store for metrics/inspection in MVP).

## Further Notes

- Evaluation criteria (from Task.md §7), in priority order: correctness first (priority ordering, at-least-once delivery, visibility timeout enforced), concurrency & thread safety, data model clarity, engineering judgment (README decisions), test quality (concurrent access, timeout expiry, DLQ overflow, priority inversion), metrics design, AI fluency.
- The follow-up session is a live walkthrough of the submission; the implementer must understand their own code and be ready to extend it.
- The `/metrics` endpoint and reaper are background concerns; correctness of enqueue/dequeue/ack under concurrency is the gating deliverable.