package queue;


import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EnqueueTest {

    private static HikariDataSource dataSource;

    @BeforeAll
    static void connect() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:5432/keychain");
        config.setUsername("postgres");
        config.setPassword("postgres");
        config.setMaximumPoolSize(2);
        dataSource = new HikariDataSource(config);
    }

    @AfterAll
    static void close() {
        dataSource.close();
    }

    // Verifies that enqueuing a message with a TTL persists the row with matching fields and a future expiry timestamp.
    @Test
    void enqueuePersistsMessageWithTtl() throws Exception {
        String queueName = "orders-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        Instant before = Instant.now();
        UUID messageId = service.enqueue(queueName, "pay-order-42", Priority.HIGH, Duration.ofMinutes(5));

        assertNotNull(messageId);

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT id, queue_name, payload, priority, ttl_expiry, created_at, redelivery_count, visibility_deadline, in_flight "
                             + "FROM messages WHERE id = ?")) {
            statement.setObject(1, messageId);
            try (ResultSet rows = statement.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(messageId, rows.getObject("id", UUID.class));
                assertEquals(queueName, rows.getString("queue_name"));
                assertEquals("pay-order-42", rows.getString("payload"));
                assertEquals(Priority.HIGH.code(), rows.getInt("priority"));
                Timestamp ttlExpiry = rows.getTimestamp("ttl_expiry");
                assertNotNull(ttlExpiry);
                assertTrue(ttlExpiry.toInstant().isAfter(before.plus(Duration.ofMinutes(4))));
                assertNotNull(rows.getTimestamp("created_at"));
                assertEquals(0, rows.getInt("redelivery_count"));
                assertNull(rows.getTimestamp("visibility_deadline"));
                assertFalse(rows.getBoolean("in_flight"));
            }
        }
    }

    // Verifies that enqueuing a message with a null TTL stores a null expiry timestamp.
    @Test
    void enqueueWithoutTtlStoresNullExpiry() throws Exception {
        String queueName = "emails-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        UUID messageId = service.enqueue(queueName, "welcome-user", Priority.LOW, null);

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT ttl_expiry FROM messages WHERE id = ?")) {
            statement.setObject(1, messageId);
            try (ResultSet rows = statement.executeQuery()) {
                assertTrue(rows.next());
                assertNull(rows.getTimestamp("ttl_expiry"));
            }
        }
    }

    // Verifies that enqueuing to a non-existent queue is rejected with QueueNotFoundException.
    @Test
    void enqueueToMissingQueueIsRejected() {
        QueueService service = new PostgresQueueService(dataSource);
        String missingQueue = "missing-" + UUID.randomUUID();

        assertThrows(QueueNotFoundException.class,
                () -> service.enqueue(missingQueue, "orphan-payload", Priority.MEDIUM, null));
    }
}