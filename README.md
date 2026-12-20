# Keychain distributed priority queue

A Java library that stores messages in PostgreSQL and delivers them at-least-once, ordered by priority then enqueue order. One process owns the queues it serves. GET `/metrics` returns Prometheus text.

Free for noncommercial use. For commercial licensing, contact navajm98@gmail.com

## How to build, run, and test

You need Java 23, Maven, and Docker. Postgres stores the rows. Call `queue.QueueService` from your process. The only HTTP endpoint in this repo is `/metrics`.

1. Start Postgres from `src/main/java/queue`:

```bash
cd src/main/java/queue
docker compose up -d
```

Wait until `keychain-postgres` is healthy (`pg_isready -U postgres -d keychain`). JDBC URL: `jdbc:postgresql://localhost:5432/keychain`. User and password: `postgres`.

2. From the repo root, compile and run the tests:

```bash
mvn test
```

That suite covers create, enqueue, dequeue, ack, reaper, DLQ, metrics, concurrency, and `LoadHarness`. To run one class: `mvn test -Dtest=ConcurrencyTest`. Tests leave UUID-named rows in the shared local database. That is leftover test data, not a production leak. Optional wipe:

```sql
TRUNCATE dead_letters, messages, queues;
```

3. Run the producer and consumer harness. The first pass is warmup. The second pass is measured.

```bash
scripts/bench.sh
```

Defaults are 4 producers, 4 consumers, 20 messages each, 2 queues, Hikari pool 16, and a 180s deadline. Pass `producers consumers perProducer queueCount` after the script, or `--repeat N`. Expect `pass=true`, `duplicates=0`, `missing=0`, and leftover messages 0. Measured numbers and the commit they were taken on live in `bench-notes.md` and `bench-runs/`.

To scrape metrics, construct `PostgresQueueService` and `queue.MetricsServer`, then GET `http://127.0.0.1:<port>/metrics`. The server binds port 0. `MetricsTest` does this.

## Decisions and trade-offs

Correctness comes first, then latency, then throughput. The targets in `decisions.md` are duplicates 0, missing 0, enqueue/dequeue/ack p95 under 100 ms, and no unexpected errors. The full list of settled choices is in `decisions.md`. This section is the short version of what the code does.

**Library API, not a network queue.** Callers use `queue.QueueService`: `createQueue`, `enqueue`, `dequeue`, `acknowledge`. GET `/metrics` returns Prometheus text from `MetricsServer`. gRPC would add codegen and a second protocol without making the tests stronger.

**Postgres is the store and the lock.** Rows live in `queues`, `messages`, and one shared `dead_letters` table. Dequeue claims with `SELECT ... FOR UPDATE SKIP LOCKED`, ordered by priority then sequence. There is no app-level per-queue lock. Two consumers on the same queue never claim the same ready row. Enqueue, dequeue, and ack each run in one database transaction.

**At-least-once delivery.** Dequeue marks the row in-flight and sets a visibility deadline from the queue setting. A background virtual thread named `keychain-reaper` wakes every 1 second (production default), returns up to 100 timed-out rows to ready, and increments `redelivery_count`. When that count would meet the queue `retry_limit`, the reaper moves the row to `dead_letters` with reason `retry_limit_exceeded` and deletes it from `messages`. Ack deletes by id. A second ack of a missing id is a no-op.

**TTL is lazy and bounded.** `dequeue` deletes at most 100 expired ready rows per call (`FOR UPDATE SKIP LOCKED`). The claim query still skips expired rows, so a leftover expired row is never returned. An unbounded `DELETE` on the dequeue path can stall a consumer and miss the p95 target. Idle queues with no consumers do not yet get a background TTL sweeper.

**Metrics mix in-process counters and live SQL gauges.** Enqueue, ack, and DLQ-move counters are `LongAdder`s incremented after commit. Ready-by-priority, in-flight, and oldest-ready-age are queried at scrape time so they cannot drift. Counters reset when the process restarts. `/metrics` only lists queues this process created. Two processes on one database would double-count gauges. That is correct for one process. It is wrong if two processes share the database.

**Trade-offs I accepted**

- Postgres over an in-memory map: durability and `SKIP LOCKED` cost a round trip. On this laptop the heavy-run enqueue p95 still stayed under 24 ms (target 100 ms). See `bench-notes.md`.
- At-least-once over exactly-once: a crash after processing but before ack redelivers. Exactly-once needs a consumer-side idempotency key we do not store.
- Bounded reaper and TTL batches (100 rows) over deleting every expired row in one statement: storage can lag on idle or overloaded queues. Latency on the hot path stays bounded.
- In-memory metric counters over `COUNT(*)` for every counter: scrapes stay cheap. Totals are wrong after restart until new traffic. Gauges stay accurate because they read the table.
- One process, one DataSource: simpler than a leader, a lease, or Redis. Horizontal scale means giving each instance a disjoint set of queue names, not a shared claim loop. That story is in the next section.

## Scalability

This MVP is one JVM and one Postgres. Producers and consumers are threads or test processes that call the library. They are not a cluster.

**Scale-out is shard by queue name.** Give each instance a disjoint set of queue names. Instance A owns `payments` and `email`. Instance B owns `billing`. A producer that enqueues to `payments` must call the process that owns `payments`. A consumer that dequeues `payments` must call that same process. Instances do not share in-process state. Each instance has its own DataSource and its own reaper.

That split is the unit of scale. Hot queues get their own instance. Cold queues share one. Adding an instance means moving some queue names to it and pointing those callers at the new process. Removing an instance is the reverse. There is no runtime rebalancer in this repo. Routing is a map from queue name to instance.

**Why not many processes on one `messages` table.** `FOR UPDATE SKIP LOCKED` would let two processes claim different rows of the same queue. You could add consumers without sharding, but both reapers would sweep the same in-flight rows, both `/metrics` scrapes would count the same gauges, and enqueue counters would no longer mean this process. Scale by owning queue names, not by sharing a claim pool. If you did share one database, you would still want one reaper owner per row and gauges that do not double-count.

**Metrics at more than one instance.** Each process serves its own `/metrics`. Prometheus scrapes all of them and sums counters. That is correct only when each queue name lives on one process. Gauges are already per-queue series, so a scraper can keep them separate by instance label.

**What does not scale automatically.** A single huge queue is still one instance and one Postgres. Splitting `payments` into `payments-0` through `payments-N` is an application-level fork of the queue name, not something `QueueService` does.

## Durability and node failure

**What is durable today.** A committed enqueue is a row in `messages`. Postgres writes it with `synchronous_commit` and `fsync` on in the local Docker setup. The JVM does not store the messages. Restart the process against the same database and the row is still there. Enqueue, dequeue, and ack each commit or roll back as one transaction. A crash mid-statement does not leave a half-claimed message.

**When a message is deleted.** Dequeue does not delete. It sets `in_flight` and `visibility_deadline`. The row leaves the system only on ack, on a DLQ move after too many visibility timeouts, or when TTL has expired. Expired TTL is an intentional drop, not a crash.

**JVM dies, Postgres stays.** In-flight rows stay in-flight with their deadlines. Start a new `PostgresQueueService` on the same DataSource. The new reaper returns those rows to ready after `visibility_deadline` (at most about one extra second after the deadline, given the 1s sweep), or moves them to `dead_letters` if `retry_limit` is reached. Callers that processed a message and died before ack will see it again. That is at-least-once.

**Postgres or the machine dies.** Committed data is on the Docker volume `keychain-pgdata`. Bring Postgres back on that volume. An in-flight SQL transaction that never committed is gone. The client already got an error. Production would add a replicated primary, automated failover, and backups with point-in-time recovery. This repo does not include those.

**Node failure with shard-by-name.** The instance that owns a queue is the only process that dequeues it. If that JVM is down, that queue is unavailable until you start a replacement that uses the same database for those queue names. Do not fail over to an empty Postgres. The messages would look missing while they still sit on the original volume. There is no leader election and no replica promotion in this service. Postgres replication is what keeps the data. You can start a new queue process on the same database.

**In-flight TTL.** If an in-flight message's `ttl_expiry` has passed, the reaper deletes it (up to 100 per sweep) and does not dead-letter it. TTL means do not deliver after this time, including while a consumer holds it.

## What I would do with more time

These are open items from `decisions.md` and from running the code.

**Storage and the reaper.** Pair the bounded TTL delete on `dequeue` with a 5-minute background sweeper so idle queues still drop expired rows (`decisions.md` §9). After an empty reaper sweep, sleep longer than 1s so a quiet process does not run a no-op query every second. A per-queue interval is still open (`decisions.md` §10).

**Metrics that survive restart.** Read enqueue, ack, and DLQ totals from the tables, or persist the counters, so `/metrics` is right after a restart. List queue names from `queues`, not only from `createQueue` in this process. Keep gauges as SQL. Count DLQ size from `dead_letters` if operators care about backlog, not only moves since boot.

**Tests and local DB.** Truncate `dead_letters`, `messages`, and `queues` after the suite so leftover UUID queues do not pile up (`decisions.md` §11). Move `docker-compose.yml` out of `src/main/java/queue`. Delete or replace `Main.java`.

**API and scale.** If callers are other services, add a thin HTTP or gRPC front for `QueueService` instead of embedding the library. If two processes must share one database, pick one reaper owner (advisory lock or session) so sweeps do not race. A runtime map from queue name to instance is still config, not code.

**Semantics I would not change first.** Exactly-once needs an idempotency key on the consumer. Per-message visibility override was left off on purpose. The p95 target is already met on this laptop at commit `625fc89c59fbd908801a4f7a1908b08e31216bf1` (see `bench-notes.md`). I would spend more time on idle-queue cleanup and durable metrics before chasing throughput.
