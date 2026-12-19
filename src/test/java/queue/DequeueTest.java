package queue;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DequeueTest {

    private static HikariDataSource dataSource;

    @BeforeAll
    static void connect() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:5432/keychain");
        config.setUsername("postgres");
        config.setPassword("postgres");
        config.setMaximumPoolSize(10);
        dataSource = new HikariDataSource(config);
    }

    @AfterAll
    static void close() {
        dataSource.close();
    }

    // Verifies that dequeue returns ready messages in strict priority order (HIGH before MEDIUM before LOW).
    @Test
    void dequeueReturnsHighestPriorityFirst() {
        String queueName = "priority-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        service.enqueue(queueName, "low-work", Priority.LOW, null);
        service.enqueue(queueName, "medium-work", Priority.MEDIUM, null);
        service.enqueue(queueName, "high-work", Priority.HIGH, null);

        assertEquals("high-work", service.dequeue(queueName).orElseThrow().payload());
        assertEquals("medium-work", service.dequeue(queueName).orElseThrow().payload());
        assertEquals("low-work", service.dequeue(queueName).orElseThrow().payload());
        assertTrue(service.dequeue(queueName).isEmpty());
    }

    // Verifies that messages with the same priority come out in FIFO insertion order.
    @Test
    void dequeueReturnsFifoWithinSamePriority() {
        String queueName = "fifo-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        UUID firstId = service.enqueue(queueName, "first-high", Priority.HIGH, null);
        UUID secondId = service.enqueue(queueName, "second-high", Priority.HIGH, null);
        UUID thirdId = service.enqueue(queueName, "third-high", Priority.HIGH, null);

        assertEquals(firstId, service.dequeue(queueName).orElseThrow().id());
        assertEquals(secondId, service.dequeue(queueName).orElseThrow().id());
        assertEquals(thirdId, service.dequeue(queueName).orElseThrow().id());
        assertTrue(service.dequeue(queueName).isEmpty());
    }

    // Verifies that a dequeued message is marked in-flight with a visibility deadline and hidden from other consumers.
    @Test
    void dequeueMarksMessageInFlightAndHidesFromOtherConsumers() throws Exception {
        String queueName = "inflight-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        UUID messageId = service.enqueue(queueName, "process-payment", Priority.HIGH, null);
        Instant beforeDequeue = Instant.now();

        Optional<Message> claimed = service.dequeue(queueName);
        assertTrue(claimed.isPresent());
        assertEquals(messageId, claimed.get().id());
        assertTrue(claimed.get().visibilityDeadline().isAfter(beforeDequeue.plusSeconds(25)));

        assertTrue(service.dequeue(queueName).isEmpty());

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT in_flight, visibility_deadline FROM messages WHERE id = ?")) {
            statement.setObject(1, messageId);
            try (ResultSet rows = statement.executeQuery()) {
                assertTrue(rows.next());
                assertTrue(rows.getBoolean("in_flight"));
                assertNotNull(rows.getTimestamp("visibility_deadline"));
            }
        }
    }

    // Verifies that TTL-expired messages are skipped at dequeue time while non-expired messages are returned.
    @Test
    void dequeueSkipsExpiredMessages() throws Exception {
        String queueName = "ttl-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        service.enqueue(queueName, "stale-high", Priority.HIGH, Duration.ofMillis(20));
        service.enqueue(queueName, "fresh-low", Priority.LOW, Duration.ofMinutes(5));

        Thread.sleep(50);

        Optional<Message> claimed = service.dequeue(queueName);
        assertTrue(claimed.isPresent());
        assertEquals("fresh-low", claimed.get().payload());
        assertTrue(service.dequeue(queueName).isEmpty());
    }

    // Verifies that concurrent consumers dequeuing from the same queue never receive the same message.
    @Test
    void concurrentDequeuesNeverReturnSameMessage() throws Exception {
        String queueName = "concurrent-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        int totalMessages = 24;
        for (int i = 0; i < totalMessages; i++) {
            Priority priority = switch (i % 3) {
                case 0 -> Priority.HIGH;
                case 1 -> Priority.MEDIUM;
                default -> Priority.LOW;
            };
            service.enqueue(queueName, "msg-" + i, priority, null);
        }

        int consumerCount = 8;
        CountDownLatch ready = new CountDownLatch(consumerCount);
        CountDownLatch start = new CountDownLatch(1);
        ConcurrentLinkedQueue<UUID> claimedIds = new ConcurrentLinkedQueue<>();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int c = 0; c < consumerCount; c++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await();
                    while (true) {
                        Optional<Message> next = service.dequeue(queueName);
                        if (next.isEmpty()) {
                            break;
                        }
                        claimedIds.add(next.get().id());
                    }
                    return null;
                }));
            }
            ready.await();
            start.countDown();
            for (Future<?> future : futures) {
                future.get();
            }
        }

        assertEquals(totalMessages, claimedIds.size());
        assertEquals(totalMessages, new HashSet<>(claimedIds).size());
    }

    // Verifies that dequeuing from a non-existent queue is rejected with QueueNotFoundException.
    @Test
    void dequeueFromMissingQueueIsRejected() {
        QueueService service = new PostgresQueueService(dataSource);
        String missingQueue = "missing-" + UUID.randomUUID();

        assertThrows(QueueNotFoundException.class, () -> service.dequeue(missingQueue));
    }
}