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
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReaperTest {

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

    // Verifies that an in-flight message whose visibility deadline is already past becomes dequeuable again with redelivery count 1.
    @Test
    void visibilityTimeoutReturnsMessageToReadyAndIncrementsRedeliveryCount() throws Exception {
        String queueName = "reaper-ready-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource, Duration.ofMillis(200));
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        UUID messageId = service.enqueue(queueName, "retry-me", Priority.HIGH, null);
        assertEquals(messageId, service.dequeue(queueName).orElseThrow().id());
        setVisibilityDeadline(messageId, Instant.now().minusSeconds(1));

        service.reapOnce();

        Message again = service.dequeue(queueName).orElseThrow();
        assertEquals(messageId, again.id());
        assertEquals("retry-me", again.payload());
        assertEquals(1, again.redeliveryCount());
        service.close();
    }

    // Verifies that an in-flight message whose TTL has already passed is deleted by the reaper and is not dequeued again.
    @Test
    void expiredInFlightMessageIsRemovedNotRequeued() throws Exception {
        String queueName = "reaper-ttl-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource, Duration.ofMillis(200));
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        UUID messageId = service.enqueue(queueName, "too-old", Priority.LOW, Duration.ofMinutes(5));
        assertEquals(messageId, service.dequeue(queueName).orElseThrow().id());
        setTtlExpiry(messageId, Instant.now().minusSeconds(1));

        service.reapOnce();

        assertTrue(service.dequeue(queueName).isEmpty());
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT 1 FROM messages WHERE id = ?")) {
            statement.setObject(1, messageId);
            try (ResultSet rows = statement.executeQuery()) {
                assertFalse(rows.next());
            }
        }
        service.close();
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