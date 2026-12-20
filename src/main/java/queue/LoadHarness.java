package queue;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public final class LoadHarness {

    private LoadHarness() {
    }

    public static Summary run(QueueService service, int producers, int consumers, int perProducer, int queueCount) {
        return run(service, producers, consumers, perProducer, queueCount, -1, Duration.ofSeconds(30));
    }

    public static Summary run(
            QueueService service,
            int producers,
            int consumers,
            int perProducer,
            int queueCount,
            int poolSize,
            Duration deadlineAfterStart) {
        String runId = UUID.randomUUID().toString();
        List<String> queues = new ArrayList<>();
        for (int index = 0; index < queueCount; index++) {
            String queueName = "harness-" + runId + "-" + index;
            service.createQueue(queueName, Duration.ofSeconds(30), 5);
            queues.add(queueName);
        }

        Set<UUID> produced = ConcurrentHashMap.newKeySet();
        Set<UUID> acked = ConcurrentHashMap.newKeySet();
        AtomicInteger duplicates = new AtomicInteger();
        AtomicBoolean producersDone = new AtomicBoolean();
        CountDownLatch start = new CountDownLatch(1);
        Instant deadline = Instant.now().plus(deadlineAfterStart);
        int expected = producers * perProducer;

        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<WorkerResult>> work = new ArrayList<>();
            for (int producer = 0; producer < producers; producer++) {
                int producerIndex = producer;
                work.add(pool.submit(() -> {
                    start.await();
                    LongSamples enqueueNanos = new LongSamples();
                    int errors = 0;
                    for (int n = 0; n < perProducer; n++) {
                        String queueName = queues.get((producerIndex + n) % queues.size());
                        long started = System.nanoTime();
                        try {
                            UUID id = service.enqueue(queueName, "body-" + producerIndex + "-" + n, Priority.MEDIUM, null);
                            enqueueNanos.add(System.nanoTime() - started);
                            produced.add(id);
                        } catch (RuntimeException exception) {
                            errors++;
                        }
                    }
                    return new WorkerResult(enqueueNanos.toArray(), new long[0], new long[0], new long[0], errors, 0, false);
                }));
            }
            for (int consumer = 0; consumer < consumers; consumer++) {
                work.add(pool.submit(() -> {
                    start.await();
                    LongSamples dequeueNanos = new LongSamples();
                    LongSamples claimNanos = new LongSamples();
                    LongSamples ackNanos = new LongSamples();
                    int errors = 0;
                    int emptyDequeues = 0;
                    while (Instant.now().isBefore(deadline)) {
                        boolean found = false;
                        for (String queueName : queues) {
                            long started = System.nanoTime();
                            Optional<Message> message;
                            try {
                                message = service.dequeue(queueName);
                            } catch (RuntimeException exception) {
                                errors++;
                                continue;
                            }
                            long elapsed = System.nanoTime() - started;
                            dequeueNanos.add(elapsed);
                            if (message.isEmpty()) {
                                emptyDequeues++;
                                continue;
                            }
                            claimNanos.add(elapsed);
                            found = true;
                            UUID id = message.get().id();
                            if (!acked.add(id)) {
                                duplicates.incrementAndGet();
                            }
                            long ackStarted = System.nanoTime();
                            try {
                                service.acknowledge(id);
                            } catch (RuntimeException exception) {
                                errors++;
                                continue;
                            }
                            ackNanos.add(System.nanoTime() - ackStarted);
                        }
                        if (!found && producersDone.get() && acked.containsAll(produced) && produced.size() == expected) {
                            return new WorkerResult(
                                    new long[0], dequeueNanos.toArray(), claimNanos.toArray(), ackNanos.toArray(), errors, emptyDequeues, false);
                        }
                    }
                    boolean unfinished = !(producersDone.get() && acked.containsAll(produced) && produced.size() == expected);
                    return new WorkerResult(
                            new long[0], dequeueNanos.toArray(), claimNanos.toArray(), ackNanos.toArray(), errors, emptyDequeues, unfinished);
                }));
            }

            long wallStart = System.nanoTime();
            start.countDown();
            List<WorkerResult> results = new ArrayList<>();
            for (int index = 0; index < producers; index++) {
                results.add(work.get(index).get());
            }
            producersDone.set(true);
            for (int index = producers; index < work.size(); index++) {
                results.add(work.get(index).get());
            }
            long wallNanos = System.nanoTime() - wallStart;

            int errors = 0;
            int emptyDequeues = 0;
            boolean timedOut = false;
            List<long[]> enqueueParts = new ArrayList<>();
            List<long[]> dequeueParts = new ArrayList<>();
            List<long[]> claimParts = new ArrayList<>();
            List<long[]> ackParts = new ArrayList<>();
            for (WorkerResult result : results) {
                errors += result.errors();
                emptyDequeues += result.emptyDequeues();
                timedOut = timedOut || result.timedOut();
                enqueueParts.add(result.enqueueNanos());
                dequeueParts.add(result.dequeueNanos());
                claimParts.add(result.claimNanos());
                ackParts.add(result.ackNanos());
            }

            long[] enqueueNanos = concat(enqueueParts);
            long[] dequeueNanos = concat(dequeueParts);
            long[] claimNanos = concat(claimParts);
            long[] ackNanos = concat(ackParts);
            Arrays.sort(enqueueNanos);
            Arrays.sort(dequeueNanos);
            Arrays.sort(claimNanos);
            Arrays.sort(ackNanos);

            int missing = 0;
            for (UUID id : produced) {
                if (!acked.contains(id)) {
                    missing++;
                }
            }
            boolean pass = produced.size() == expected
                    && acked.size() == produced.size()
                    && duplicates.get() == 0
                    && missing == 0
                    && errors == 0
                    && !timedOut;
            Summary summary = new Summary(
                    produced.size(),
                    acked.size(),
                    duplicates.get(),
                    missing,
                    errors,
                    pass,
                    wallNanos,
                    percentileMs(enqueueNanos, 50),
                    percentileMs(enqueueNanos, 95),
                    percentileMs(enqueueNanos, 99),
                    percentileMs(dequeueNanos, 50),
                    percentileMs(dequeueNanos, 95),
                    percentileMs(dequeueNanos, 99),
                    percentileMs(ackNanos, 50),
                    percentileMs(ackNanos, 95),
                    percentileMs(ackNanos, 99),
                    percentileMs(claimNanos, 50),
                    percentileMs(claimNanos, 95),
                    percentileMs(claimNanos, 99),
                    producers,
                    consumers,
                    perProducer,
                    queueCount,
                    poolSize,
                    dequeueNanos.length,
                    emptyDequeues,
                    timedOut,
                    runId);
            System.out.println(summary.text());
            return summary;
        } catch (Exception exception) {
            throw new IllegalStateException("harness failed", exception);
        }
    }

    public static void main(String[] args) {
        if (args.length != 0 && args.length != 6) {
            System.err.println("usage: LoadHarness [producers consumers perProducer queueCount poolSize deadlineSeconds]");
            System.exit(2);
        }
        int producers = args.length == 0 ? 4 : Integer.parseInt(args[0]);
        int consumers = args.length == 0 ? 4 : Integer.parseInt(args[1]);
        int perProducer = args.length == 0 ? 20 : Integer.parseInt(args[2]);
        int queueCount = args.length == 0 ? 2 : Integer.parseInt(args[3]);
        int poolSize = args.length == 0 ? 16 : Integer.parseInt(args[4]);
        int deadlineSeconds = args.length == 0 ? 180 : Integer.parseInt(args[5]);
        if (producers < 1 || consumers < 1 || perProducer < 1 || queueCount < 1 || poolSize < 1 || deadlineSeconds < 1) {
            System.err.println("all arguments must be positive");
            System.exit(2);
        }

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:5432/keychain");
        config.setUsername("postgres");
        config.setPassword("postgres");
        config.setMaximumPoolSize(poolSize);
        HikariDataSource dataSource = new HikariDataSource(config);
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try {
            System.out.println("phase=warmup");
            Summary warmup = run(
                    service,
                    producers,
                    consumers,
                    perProducer,
                    queueCount,
                    poolSize,
                    Duration.ofSeconds(deadlineSeconds));
            Proof warmupProof = countRemaining(dataSource, warmup.runId());
            System.out.println(warmupProof.text());
            if (!warmup.pass() || warmupProof.remainingMessages() != 0 || warmupProof.deadLetters() != 0) {
                System.exit(1);
            }
            System.out.println("phase=measured");
            Summary summary = run(
                    service,
                    producers,
                    consumers,
                    perProducer,
                    queueCount,
                    poolSize,
                    Duration.ofSeconds(deadlineSeconds));
            Proof proof = countRemaining(dataSource, summary.runId());
            System.out.println(proof.text());
            if (!summary.pass() || proof.remainingMessages() != 0 || proof.deadLetters() != 0) {
                System.exit(1);
            }
        } finally {
            service.close();
            dataSource.close();
        }
    }

    private static Proof countRemaining(HikariDataSource dataSource, String runId) {
        String pattern = "harness-" + runId + "-%";
        String messagesSql = "SELECT count(*) FROM messages WHERE queue_name LIKE ?";
        String deadSql = "SELECT count(*) FROM dead_letters WHERE queue_name LIKE ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement messages = connection.prepareStatement(messagesSql);
             PreparedStatement dead = connection.prepareStatement(deadSql)) {
            messages.setString(1, pattern);
            dead.setString(1, pattern);
            long remaining;
            long deadLetters;
            try (ResultSet rows = messages.executeQuery()) {
                rows.next();
                remaining = rows.getLong(1);
            }
            try (ResultSet rows = dead.executeQuery()) {
                rows.next();
                deadLetters = rows.getLong(1);
            }
            return new Proof(remaining, deadLetters);
        } catch (SQLException exception) {
            throw new IllegalStateException("proof query failed", exception);
        }
    }

    private static long[] concat(List<long[]> parts) {
        int total = 0;
        for (long[] part : parts) {
            total += part.length;
        }
        long[] all = new long[total];
        int cursor = 0;
        for (long[] part : parts) {
            System.arraycopy(part, 0, all, cursor, part.length);
            cursor += part.length;
        }
        return all;
    }

    static double percentileMs(long[] sortedNanos, double percentile) {
        if (sortedNanos.length == 0) {
            return Double.NaN;
        }
        int index = (int) Math.ceil(percentile / 100.0 * sortedNanos.length) - 1;
        if (index < 0) {
            index = 0;
        }
        if (index >= sortedNanos.length) {
            index = sortedNanos.length - 1;
        }
        return sortedNanos[index] / 1_000_000.0;
    }

    private static String ms(double value) {
        if (Double.isNaN(value)) {
            return "na";
        }
        return String.format(Locale.ROOT, "%.2f", value);
    }

    private static String rate(int count, long wallNanos) {
        if (wallNanos <= 0) {
            return "0.0";
        }
        double perSecond = count / (wallNanos / 1_000_000_000.0);
        return String.format(Locale.ROOT, "%.1f", perSecond);
    }

    private record WorkerResult(
            long[] enqueueNanos,
            long[] dequeueNanos,
            long[] claimNanos,
            long[] ackNanos,
            int errors,
            int emptyDequeues,
            boolean timedOut) {
    }

    private static final class LongSamples {
        private long[] values = new long[16];
        private int size;

        void add(long value) {
            if (size == values.length) {
                values = Arrays.copyOf(values, values.length * 2);
            }
            values[size++] = value;
        }

        long[] toArray() {
            return Arrays.copyOf(values, size);
        }
    }

    private record Proof(long remainingMessages, long deadLetters) {
        String text() {
            return "proof remainingMessages=" + remainingMessages + " deadLetters=" + deadLetters;
        }
    }

    public record Summary(
            int enqueued,
            int acked,
            int duplicates,
            int missing,
            int errors,
            boolean pass,
            long wallNanos,
            double enqueueP50Ms,
            double enqueueP95Ms,
            double enqueueP99Ms,
            double dequeueP50Ms,
            double dequeueP95Ms,
            double dequeueP99Ms,
            double ackP50Ms,
            double ackP95Ms,
            double ackP99Ms,
            double claimP50Ms,
            double claimP95Ms,
            double claimP99Ms,
            int producers,
            int consumers,
            int perProducer,
            int queueCount,
            int poolSize,
            int dequeueCalls,
            int emptyDequeues,
            boolean timedOut,
            String runId) {

        public String text() {
            return "enqueued=" + enqueued
                    + " acked=" + acked
                    + " duplicates=" + duplicates
                    + " missing=" + missing
                    + " errors=" + errors
                    + " wallMs=" + String.format(Locale.ROOT, "%.1f", wallNanos / 1_000_000.0)
                    + " enqueueOpsPerSec=" + rate(enqueued, wallNanos)
                    + " ackOpsPerSec=" + rate(acked, wallNanos)
                    + " enqueueP50Ms=" + ms(enqueueP50Ms)
                    + " enqueueP95Ms=" + ms(enqueueP95Ms)
                    + " enqueueP99Ms=" + ms(enqueueP99Ms)
                    + " dequeueP50Ms=" + ms(dequeueP50Ms)
                    + " dequeueP95Ms=" + ms(dequeueP95Ms)
                    + " dequeueP99Ms=" + ms(dequeueP99Ms)
                    + " ackP50Ms=" + ms(ackP50Ms)
                    + " ackP95Ms=" + ms(ackP95Ms)
                    + " ackP99Ms=" + ms(ackP99Ms)
                    + " claimP50Ms=" + ms(claimP50Ms)
                    + " claimP95Ms=" + ms(claimP95Ms)
                    + " claimP99Ms=" + ms(claimP99Ms)
                    + " producers=" + producers
                    + " consumers=" + consumers
                    + " perProducer=" + perProducer
                    + " queueCount=" + queueCount
                    + " poolSize=" + poolSize
                    + " dequeueCalls=" + dequeueCalls
                    + " emptyDequeues=" + emptyDequeues
                    + " timedOut=" + timedOut
                    + " runId=" + runId
                    + " " + (pass ? "PASS" : "FAIL");
        }
    }
}
