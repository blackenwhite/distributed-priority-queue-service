# InMemoryQueueService — Decision Log

Frozen shared design from the grill session. Source of truth for implementation.

**Status:** frozen  
**Do not implement from guesswork** — follow this log and `Task.md`.

---

## Requirements authority

1. **`Task.md` is the source of truth** for requirements at all times.
2. If `Task.md` is silent on a detail → **ask the human**.
3. If both are stuck → mimic existing `PostgresQueueService` behavior (do not invent a third semantics).
4. Priority of engineering goals: **correctness first**, then latency, then throughput.

`decisions.md` was written for `PostgresQueueService` — do not treat it as authority for this impl unless we explicitly fall through to step 3 above.

---

## What we are building

- Second implementation: `queue.InMemoryQueueService`
- Implements `QueueService`: `createQueue`, `enqueue`, `dequeue`, `acknowledge`
- Same package `queue` as Postgres (shared types, package-private test hooks)
- Also: `AutoCloseable`, package-private `reapOnce()`, `metricsText()`
- **Not** on the `QueueService` interface: reaper control and metrics text
- Fully **in-process heap**; state is lost on restart / process death
- Thread-safe under concurrent producers and consumers

---

## Concurrency model

- **One lock per queue.** Different queues must not share locks.
- Never hold two queue locks at once.
- Mutate ready / in-flight / DLQ **only** under that queue’s lock.
- Process-wide concurrent map: **`messageId → queueName`** for ack routing only (not a second source of truth for message body/state).
  - Insert when the message is first accepted.
  - Remove when the message is fully gone (ack, TTL drop, or DLQ move).
- `acknowledge` / reaper: look up queue name → take **that** queue’s lock → mutate. If the message is already gone after locking → **no-op**.

---

## Per-queue data structures (under the queue lock)

| Structure | Shape | Role |
|---|---|---|
| Settings | visibility timeout, retry limit | From `createQueue` |
| Ready | **Three `ArrayDeque`s** — HIGH / MEDIUM / LOW | Enqueue = `addLast` on that priority; dequeue = poll HIGH, else MEDIUM, else LOW (FIFO within priority) |
| In-flight | **`Map` by message id** | Holds message + `visibilityDeadline` + `redeliveryCount`; order among in-flight does not matter |
| DLQ | Collection under same lock | Append when moved to dead-letter; **not** returned by normal `dequeue` (no `dequeueDlq` in v1) |

Why three `ArrayDeque`s (not one `PriorityQueue` / lock-free structures): under a per-queue lock, three FIFOs give O(1) enqueue/dequeue, obvious same-priority FIFO, and less race surface than concurrent collections inside the locked region.

---

## Lifecycle semantics

### createQueue

- Create named queue with visibility timeout and retry limit.
- Duplicate name → **`DuplicateQueueException`** (reject; do not overwrite). First create wins.

### enqueue

- Missing queue → **`QueueNotFoundException`** (no auto-create).
- Accept payload, priority, optional TTL; return unique message id.
- Place on the matching ready FIFO; register `messageId → queueName`.

### dequeue

- Missing queue → **`QueueNotFoundException`**.
- Empty (no ready, non-expired message) → `Optional.empty()`.
- Skip/drop **ready** messages whose TTL is already past (never hand them to a consumer).
- Take highest-priority available ready message → move to in-flight.
- Set `visibilityDeadline = now + queue visibility timeout`.
- First dequeue does **not** bump `redeliveryCount`.

### acknowledge

- By message UUID.
- Resolve queue via global map → lock queue → remove if present.
- Unknown id or second ack → **silent no-op** (no throw; no ack metric bump if nothing removed).

### Reaper (visibility timeout / retry / DLQ)

- **Background virtual thread** that **waits until the next visibility deadline** (not a blind fixed tick).
- Package-private **`reapOnce()`** for deterministic tests.
- **`close()`** stops the reaper thread.
- Per queue, under that queue’s lock, for in-flight messages whose visibility deadline is past:
  1. If TTL already past → **drop** (no requeue, no DLQ).
  2. Else if **`redeliveryCount + 1 >= retryLimit`** → move to DLQ, remove from in-flight, drop map entry, bump DLQ counter.
  3. Else increment `redeliveryCount`, clear deadline, return to the correct priority ready FIFO.

Something must run without waiting for a consumer so timed-out in-flight messages become visible again (Task.md). Deadline-wake is preferred over fixed-interval for idle cost and tighter timeouts; `reapOnce()` keeps tests controllable.

### TTL summary

- **Ready:** lazy drop on dequeue.
- **In-flight + TTL past:** reaper drops (no requeue, no DLQ).
- No separate TTL-only sweeper thread.

---

## Metrics

- Off the `QueueService` interface; exposed via **`metricsText()`** on the concrete impl.
- **Counters** (`LongAdder` or equivalent) on the hot path: enqueues, acknowledges, DLQ moves.
- **Gauges** computed on read: lock **one queue at a time** and scan — ready counts by priority, in-flight count, oldest ready (non-expired, non-in-flight) age.
- Meanings must satisfy Task.md §4 (oldest message age, message count by priority, in-flight, throughput/rates as designed, DLQ/failures). Exact Prometheus names: follow Task.md; if silent, ask before inventing; if stuck, match Postgres.

---

## Testing stance

- Inject a **clock** (`Instant` source) into `InMemoryQueueService`.
- Advance time in tests and call **`reapOnce()`** — do not rely on SQL `UPDATE` (that path is Postgres-only).
- Concurrency tests must exercise shared queues with multiple producers/consumers against this impl.

---

## Explicit non-goals (this freeze)

- Durability across restart
- Horizontal multi-instance coordination in code (README may describe a future story)
- DLQ consume/drain API in v1
- Changing `QueueService` interface shape for metrics/reaper
- Treating `decisions.md` as binding for this impl

---

## Settled checklist (grill rounds)

- [x] Task.md SoT; ask if silent; else Postgres if both stuck
- [x] Heap-only durability
- [x] One lock per queue + global id→queueName routing + four race rules
- [x] Three ready `ArrayDeque`s; in-flight `Map`; DLQ storage-only
- [x] Deadline-wake reaper + `reapOnce` + `close`
- [x] TTL lazy ready + reaper drop for in-flight+TTL past
- [x] DLQ trip: `redeliveryCount + 1 >= retryLimit` on reaper path
- [x] Duplicate / missing queue exceptions; ack no-op
- [x] `metricsText` + lock-and-scan gauges + `LongAdder` counters
- [x] Injectable clock for tests
