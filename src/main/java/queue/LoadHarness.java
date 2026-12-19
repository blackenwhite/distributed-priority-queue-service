package queue;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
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
        List<String> queues = new ArrayList<>();
        for (int index = 0; index < queueCount; index++) {
            String queueName = "harness-" + index + "-" + UUID.randomUUID();
            service.createQueue(queueName, Duration.ofSeconds(30), 5);
            queues.add(queueName);
        }

        Set<UUID> produced = ConcurrentHashMap.newKeySet();
        Set<UUID> acked = ConcurrentHashMap.newKeySet();
        AtomicInteger duplicates = new AtomicInteger();
        AtomicBoolean producersDone = new AtomicBoolean();
        CountDownLatch start = new CountDownLatch(1);
        Instant deadline = Instant.now().plusSeconds(30);

        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> work = new ArrayList<>();
            for (int producer = 0; producer < producers; producer++) {
                int producerIndex = producer;
                work.add(pool.submit(() -> {
                    start.await();
                    for (int n = 0; n < perProducer; n++) {
                        String queueName = queues.get((producerIndex + n) % queues.size());
                        UUID id = service.enqueue(queueName, "body-" + producerIndex + "-" + n, Priority.MEDIUM, null);
                        produced.add(id);
                    }
                    return null;
                }));
            }
            for (int consumer = 0; consumer < consumers; consumer++) {
                work.add(pool.submit(() -> {
                    start.await();
                    while (Instant.now().isBefore(deadline)) {
                        boolean found = false;
                        for (String queueName : queues) {
                            Optional<Message> message = service.dequeue(queueName);
                            if (message.isEmpty()) {
                                continue;
                            }
                            found = true;
                            UUID id = message.get().id();
                            if (!acked.add(id)) {
                                duplicates.incrementAndGet();
                            }
                            service.acknowledge(id);
                        }
                        if (!found && producersDone.get() && acked.containsAll(produced) && produced.size() == producers * perProducer) {
                            return null;
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            for (int index = 0; index < producers; index++) {
                work.get(index).get();
            }
            producersDone.set(true);
            for (int index = producers; index < work.size(); index++) {
                work.get(index).get();
            }
        } catch (Exception exception) {
            throw new IllegalStateException("harness failed", exception);
        }

        int missing = 0;
        for (UUID id : produced) {
            if (!acked.contains(id)) {
                missing++;
            }
        }
        boolean pass = produced.size() == producers * perProducer
                && acked.size() == produced.size()
                && duplicates.get() == 0
                && missing == 0;
        Summary summary = new Summary(produced.size(), acked.size(), duplicates.get(), missing, pass);
        System.out.println(summary.text());
        return summary;
    }

    public static void main(String[] args) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:5432/keychain");
        config.setUsername("postgres");
        config.setPassword("postgres");
        config.setMaximumPoolSize(16);
        HikariDataSource dataSource = new HikariDataSource(config);
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try {
            Summary summary = run(service, 4, 4, 20, 2);
            if (!summary.pass()) {
                throw new IllegalStateException(summary.text());
            }
        } finally {
            service.close();
            dataSource.close();
        }
    }

    public record Summary(int enqueued, int acked, int duplicates, int missing, boolean pass) {
        public String text() {
            return "enqueued=" + enqueued
                    + " acked=" + acked
                    + " duplicates=" + duplicates
                    + " missing=" + missing
                    + " " + (pass ? "PASS" : "FAIL");
        }
    }
}
