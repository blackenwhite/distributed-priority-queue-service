package queue;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConcurrencyTest {

    private static HikariDataSource dataSource;

    @BeforeAll
    static void connect() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:5432/keychain");
        config.setUsername("postgres");
        config.setPassword("postgres");
        config.setMaximumPoolSize(16);
        dataSource = new HikariDataSource(config);
    }

    @AfterAll
    static void close() {
        dataSource.close();
    }

    // Verifies that many producers can enqueue together and every message is dequeued and acked once.
    @Test
    void concurrentProducersEnqueueEveryMessageOnce() throws Exception {
        String queueName = "producers-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 5);
        int threads = 8;
        int perThread = 10;
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<List<UUID>>> futures = new ArrayList<>();
            for (int thread = 0; thread < threads; thread++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    List<UUID> ids = new ArrayList<>();
                    for (int n = 0; n < perThread; n++) {
                        ids.add(service.enqueue(queueName, "p-" + n, Priority.MEDIUM, null));
                    }
                    return ids;
                }));
            }
            start.countDown();
            Set<UUID> enqueued = new HashSet<>();
            for (Future<List<UUID>> future : futures) {
                enqueued.addAll(future.get());
            }
            assertEquals(threads * perThread, enqueued.size());

            Set<UUID> acked = new HashSet<>();
            while (acked.size() < enqueued.size()) {
                Optional<Message> message = service.dequeue(queueName);
                assertTrue(message.isPresent());
                assertTrue(acked.add(message.get().id()));
                service.acknowledge(message.get().id());
            }
            assertEquals(enqueued, acked);
            assertTrue(service.dequeue(queueName).isEmpty());
        } finally {
            service.close();
        }
    }

    // Verifies that many consumers never receive the same message while it is in flight.
    @Test
    void concurrentConsumersNeverShareAnInFlightMessage() throws Exception {
        String queueName = "consumers-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 5);
        int messageCount = 40;
        Set<UUID> enqueued = new HashSet<>();
        for (int n = 0; n < messageCount; n++) {
            enqueued.add(service.enqueue(queueName, "c-" + n, Priority.HIGH, null));
        }
        CountDownLatch start = new CountDownLatch(1);
        ConcurrentLinkedQueue<UUID> claimed = new ConcurrentLinkedQueue<>();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int thread = 0; thread < 8; thread++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    while (true) {
                        Optional<Message> message = service.dequeue(queueName);
                        if (message.isEmpty()) {
                            return null;
                        }
                        claimed.add(message.get().id());
                    }
                }));
            }
            start.countDown();
            for (Future<?> future : futures) {
                future.get();
            }
        } finally {
            service.close();
        }
        assertEquals(messageCount, claimed.size());
        assertEquals(enqueued, new HashSet<>(claimed));
    }

    // Verifies that ready HIGH messages are dequeued before ready MEDIUM and LOW messages.
    @Test
    void readyHighMessagesLeaveBeforeLowerPriorities() {
        String queueName = "priority-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try {
            service.createQueue(queueName, Duration.ofSeconds(30), 3);
            service.enqueue(queueName, "low", Priority.LOW, null);
            service.enqueue(queueName, "medium", Priority.MEDIUM, null);
            service.enqueue(queueName, "high-1", Priority.HIGH, null);
            service.enqueue(queueName, "high-2", Priority.HIGH, null);

            assertEquals(Priority.HIGH, service.dequeue(queueName).orElseThrow().priority());
            assertEquals(Priority.HIGH, service.dequeue(queueName).orElseThrow().priority());
            assertEquals(Priority.MEDIUM, service.dequeue(queueName).orElseThrow().priority());
            assertEquals(Priority.LOW, service.dequeue(queueName).orElseThrow().priority());
        } finally {
            service.close();
        }
    }

    // Verifies that a LOW message is not returned while a HIGH message is already ready.
    @Test
    void lowIsNotDequeuedWhileHighIsReady() throws Exception {
        String queueName = "inversion-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);
        service.enqueue(queueName, "low-first", Priority.LOW, null);
        CountDownLatch highIsReady = new CountDownLatch(1);
        CountDownLatch startDequeue = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Message> claimed = pool.submit(() -> {
                highIsReady.await();
                startDequeue.countDown();
                return service.dequeue(queueName).orElseThrow();
            });
            service.enqueue(queueName, "high-later", Priority.HIGH, null);
            highIsReady.countDown();
            startDequeue.await();
            assertEquals(Priority.HIGH, claimed.get().priority());
        } finally {
            service.close();
        }
    }

    // Verifies that an unacked message becomes dequeuable again after its visibility deadline passes.
    @Test
    void visibilityTimeoutMakesTheMessageDequeuableAgain() throws Exception {
        String queueName = "timeout-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try {
            service.createQueue(queueName, Duration.ofSeconds(30), 3);
            UUID messageId = service.enqueue(queueName, "retry", Priority.HIGH, null);
            assertEquals(messageId, service.dequeue(queueName).orElseThrow().id());
            assertTrue(service.dequeue(queueName).isEmpty());
            setVisibilityDeadline(messageId, Instant.now().minusSeconds(1));
            service.reapOnce();
            Message again = service.dequeue(queueName).orElseThrow();
            assertEquals(messageId, again.id());
            assertEquals(1, again.redeliveryCount());
        } finally {
            service.close();
        }
    }

    // Verifies that a message past the retry limit moves to the dead-letter table and is not dequeued.
    @Test
    void messagePastRetryLimitIsNotDequeued() throws Exception {
        String queueName = "dlq-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try {
            service.createQueue(queueName, Duration.ofSeconds(30), 1);
            UUID messageId = service.enqueue(queueName, "drop", Priority.MEDIUM, null);
            service.dequeue(queueName);
            setVisibilityDeadline(messageId, Instant.now().minusSeconds(1));
            service.reapOnce();
            assertTrue(service.dequeue(queueName).isEmpty());
        } finally {
            service.close();
        }
    }

    // Verifies that a message whose TTL has passed is not dequeued, including after a reap.
    @Test
    void expiredMessageIsNeverDequeued() throws Exception {
        String queueName = "ttl-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try {
            service.createQueue(queueName, Duration.ofSeconds(30), 3);
            UUID expiredReady = service.enqueue(queueName, "stale-ready", Priority.HIGH, Duration.ofMinutes(5));
            setTtlExpiry(expiredReady, Instant.now().minusSeconds(1));
            service.enqueue(queueName, "fresh", Priority.LOW, null);

            Message claimed = service.dequeue(queueName).orElseThrow();
            assertEquals("fresh", claimed.payload());
            setTtlExpiry(claimed.id(), Instant.now().minusSeconds(1));
            service.reapOnce();
            assertTrue(service.dequeue(queueName).isEmpty());
        } finally {
            service.close();
        }
    }

    // Verifies that an acknowledged message stays gone after a later reap.
    @Test
    void acknowledgedMessageIsNotRedelivered() throws Exception {
        String queueName = "acked-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try {
            service.createQueue(queueName, Duration.ofSeconds(30), 3);
            UUID messageId = service.enqueue(queueName, "done", Priority.HIGH, null);
            service.dequeue(queueName);
            service.acknowledge(messageId);
            service.reapOnce();
            assertTrue(service.dequeue(queueName).isEmpty());
        } finally {
            service.close();
        }
    }

    private static void setVisibilityDeadline(UUID messageId, Instant deadline) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "UPDATE messages SET visibility_deadline = ? WHERE id = ?")) {
            statement.setTimestamp(1, Timestamp.from(deadline));
            statement.setObject(2, messageId);
            statement.executeUpdate();
        }
    }

    private static void setTtlExpiry(UUID messageId, Instant ttlExpiry) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "UPDATE messages SET ttl_expiry = ? WHERE id = ?")) {
            statement.setTimestamp(1, Timestamp.from(ttlExpiry));
            statement.setObject(2, messageId);
            statement.executeUpdate();
        }
    }
}
