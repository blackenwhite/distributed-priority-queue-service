# Keychain — Implementation Tickets

Source: `spec.md` + `decisions.md` + `Task.md`.
No issue tracker configured; tickets live here in dependency order (`01` first). Each ticket is a **tracer bullet**: a narrow but complete vertical slice (schema → API → test) that is demoable/verifiable on its own. Domain vocabulary follows `decisions.md`/`Task.md` (queue, message, payload, priority HIGH/MEDIUM/LOW, message ID, enqueue, dequeue, acknowledge, in-flight, visibility timeout, visibility deadline, TTL, redelivery count, retry limit, dead-letter queue/DLQ, at-least-once delivery, reaper, lazy TTL expiry, per-queue locking, LongAdder metrics).

Status convention: `ready-for-agent` = all blockers done and work can start.

---

## 01: Foundation — Maven deps, Postgres connection, `queues` table, create-queue API

**Blocked by:** None (can start immediately)

**What to build:** Stand up the build (Java 23 + Maven, Postgres JDBC driver, a tiny embedded HTTP server for `/metrics`), a Postgres connection pool, the `queues` table (name, visibility timeout, retry limit, created-at), and the library-API `createQueue(name, visibilityTimeout, retryLimit)` operation. Persist a queue to Postgres and read it back.

**Acceptance criteria:**
- [x] `mvn compile` succeeds with Java 23 and Postgres JDBC on the classpath
- [x] A `DataSource`/connection pool to a local Postgres (Docker) is obtainable
- [x] `queues` table exists with name (unique), visibility timeout, retry limit
- [x] `createQueue` persists a queue and returns it; duplicate name is rejected
- [x] Test: create a queue via the API, query the DB, confirm the row exists

---

## 02: Enqueue — `messages` table, enqueue API

**Blocked by:** 01

**What to build:** Add the `messages` table (id UUID PK, queue name FK, payload, priority, TTL expiry, created-at, redelivery count, visibility deadline, in-flight flag). Implement `enqueue(queueName, payload, priority, ttl)` returning a UUID message ID in a single Postgres transaction.

**Acceptance criteria:**
- [x] `messages` table exists with FK to `queues`
- [x] `enqueue` inserts a message in one transaction and returns a UUID message ID
- [x] Optional TTL is stored as an expiry timestamp; null TTL = no expiry
- [x] Test: enqueue to an existing queue, read the row back, confirm fields match

---

## 03: Dequeue — priority order, FIFO within priority, in-flight marking, TTL-at-dequeue

**Blocked by:** 02

**What to build:** Implement `dequeue(queueName)` returning the highest-priority available (non-expired, not in-flight) message, FIFO within the same priority, using `SELECT ... FOR UPDATE SKIP LOCKED` within a single transaction. Mark the message in-flight with a visibility deadline (= now + queue visibility timeout). Skip TTL-expired messages (lazy expiry at dequeue time).

**Acceptance criteria:**
- [x] Dequeue returns the highest-priority ready message (HIGH before MEDIUM before LOW)
- [x] Same-priority messages come out in FIFO (insertion) order
- [x] Dequeued message is marked in-flight with a visibility deadline; not visible to other consumers
- [x] TTL-expired messages are skipped at dequeue time (not returned)
- [x] Concurrent dequeues on the same queue never hand out the same message (SKIP LOCKED)
- [x] Test: enqueue HIGH+MEDIUM+LOW, dequeue → HIGH first; enqueue two HIGH, dequeue → FIFO order

---

## 04: Acknowledge — permanent removal by ID

**Blocked by:** 03

**What to build:** Implement `acknowledge(messageId)` that deletes the message (ready or in-flight) in a single transaction, permanently removing it. Acknowledging an already-acknowledged or unknown ID is a defined no-op (does not throw).

**Acceptance criteria:**
- [x] `acknowledge` removes the message from `messages` permanently
- [x] An acked message is not returned by subsequent dequeues
- [x] Ack of unknown/already-acked ID is a safe no-op
- [x] Test: dequeue a message, ack it, dequeue again → message is gone

---

## 05: Visibility timeout & reaper — virtual-thread reaper, deadline heap, expired in-flight → ready, TTL-at-reap

**Blocked by:** 03

**What to build:** One background virtual-thread reaper sweeping a deadline heap of in-flight messages. When a visibility deadline passes without an ack, return the message to ready state and increment its redelivery count. Also apply lazy TTL expiry at reap time (expired in-flight messages are removed, not re-queued).

**Acceptance criteria:**
- [x] A single virtual-thread reaper runs for the service lifetime
- [x] In-flight message whose visibility deadline passes returns to ready (visible again)
- [x] Redelivery count increments on each visibility-timeout return-to-ready
- [x] TTL-expired in-flight messages are removed by the reaper, not re-queued
- [x] Test: dequeue a message, do not ack, wait past visibility timeout → message dequeuable again

---

## 06: DLQ & retry limit — redelivery count, over-limit → `dead_letters` table

**Blocked by:** 05

**What to build:** Add the `dead_letters` table per queue (message id, payload, priority, reason, moved-at). When the reaper returns a message to ready and its redelivery count exceeds the queue's retry limit, move it to `dead_letters` instead (remove from `messages`). DLQ messages are not dequeuable.

**Acceptance criteria:**
- [x] `dead_letters` table exists per queue
- [x] Message whose redelivery count exceeds retry limit moves to `dead_letters` on the next reap
- [x] DLQ message is not returned by dequeue
- [x] Test: dequeue + let timeout expire (retry-limit times) → message ends in DLQ, not ready

---

## 07: `/metrics` endpoint — Prometheus text, per-queue gauges + counters

**Blocked by:** 04, 06 (needs enqueue/ack/DLQ mutation sources for counters)

**What to build:** Thin HTTP `/metrics` server returning Prometheus text format. Per-queue gauges: oldest message age (seconds), message count by priority (HIGH/MEDIUM/LOW), messages in flight. Per-queue counters: enqueues, acknowledges, DLQ moves. Updates mostly incremental via `LongAdder`; oldest-age recomputed lazily.

**Acceptance criteria:**
- [x] `GET /metrics` returns Prometheus text format (`# TYPE`, `# HELP`, metric lines)
- [x] Per-queue counter for enqueues increments on each enqueue
- [x] Per-queue counter for acknowledges increments on each ack
- [x] Per-queue counter for DLQ moves increments on each DLQ move
- [x] Per-queue gauge for messages in flight reflects current in-flight count
- [x] Test: hit `/metrics` after known operations, confirm counter/gauge values match

---

## 08: Concurrency & edge-case tests — timeout expiry, DLQ overflow, priority ordering/inversion, TTL

**Blocked by:** 07 (all functionality implemented)

**What to build:** A focused test suite asserting only external behavior via the QueueService API (no internal lock/map inspection). Deterministic concurrency assertions using latches/barriers rather than sleeps where avoidable.

**Acceptance criteria:**
- [ ] Concurrent producers (many threads enqueueing) do not corrupt queue state; every enqueued message is eventually dequeuable/acked exactly once
- [ ] Concurrent consumers (many threads dequeuing) never receive the same in-flight message
- [ ] Priority ordering holds under concurrency: HIGH always dequeued before MEDIUM/LOW when ready
- [ ] No priority inversion: a LOW message is not dequeued while a HIGH message is ready
- [ ] Visibility-timeout expiry returns message to ready (at-least-once redelivery)
- [ ] DLQ overflow: message over retry limit moves to DLQ and stops being dequeued
- [ ] TTL: expired message never dequeued (lazy expiry at dequeue and reap)
- [ ] Ack removes message permanently (not redelivered after ack)

---

## 09: Producer/consumer test harness — enqueue → dequeue → ack under concurrency

**Blocked by:** 08

**What to build:** A runnable producer/consumer harness demonstrating the full enqueue → dequeue → ack flow under concurrent load, with multiple producers and consumers on shared queues, reporting end-to-end success (every enqueued, non-DLQ message eventually acked exactly once).

**Acceptance criteria:**
- [ ] Harness spins up N producers and M consumers on shared queues
- [ ] Every enqueued message (that does not hit DLQ) is acked exactly once
- [ ] No message is lost or double-acked under concurrency
- [ ] Harness runs to completion and prints a pass/fail summary

---

## 10: README — decisions, trade-offs, scalability story, what you'd do with more time

**Blocked by:** 09

**What to build:** The submission README documenting key decisions (from `decisions.md`), trade-offs (simplicity vs. performance vs. correctness), the single-instance MVP and shard-by-queue-name scale-out story, durability guarantees, node-failure handling, and how to build/run/test.

**Acceptance criteria:**
- [ ] Build/run/test instructions included
- [ ] Key decisions and trade-offs documented
- [ ] Scalability story: shard queues by name across instances, no shared state
- [ ] Durability story and node-failure handling documented
- [ ] "What you'd do with more time" section included

---

## Frontier (can start now)

Ticket **01** is the only unblocked ticket. Once 01 lands, **02** unlocks; once 02 lands, **03** unlocks; 03 unlocks both **04** and **05** (parallel); 05 unlocks **06**; **04**+**06** unlock **07**; then **08 → 09 → 10** linearly.

---

## Notes

- Granularity is deliberately small enough that each ticket fits one context window and lands green independently where possible.
- No file paths or code snippets are hardcoded in acceptance criteria (they go stale); they describe observable behavior via the QueueService API and `/metrics`.
- If any ticket feels too coarse or too fine, or a blocking edge looks wrong, say so and I'll reshape before work begins.