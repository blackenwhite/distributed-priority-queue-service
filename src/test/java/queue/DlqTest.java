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

class DlqTest {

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

    // Verifies that a message that times out retry_limit times is moved to dead_letters and is not dequeued again.
    @Test
    void messageMovesToDlqAfterRetryLimitTimeouts() throws Exception {
        String queueName = "dlq-limit-" + UUID.randomUUID();
        int retryLimit = 2;
        PostgresQueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), retryLimit);

        UUID messageId = service.enqueue(queueName, "give-up", Priority.HIGH, null);
        for (int attempt = 0; attempt < retryLimit; attempt++) {
            assertEquals(messageId, service.dequeue(queueName).orElseThrow().id());
            setVisibilityDeadline(messageId, Instant.now().minusSeconds(1));
            service.reapOnce();
        }

        assertTrue(service.dequeue(queueName).isEmpty());
        assertFalse(messageExists(messageId));
        assertEquals("retry_limit_exceeded", deadLetterReason(messageId));
        service.close();
    }

    // Verifies that a message that has timed out fewer times than retry_limit stays ready and is not copied to dead_letters.
    @Test
    void messageUnderRetryLimitStaysReady() throws Exception {
        String queueName = "dlq-under-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 2);

        UUID messageId = service.enqueue(queueName, "try-again", Priority.MEDIUM, null);
        assertEquals(messageId, service.dequeue(queueName).orElseThrow().id());
        setVisibilityDeadline(messageId, Instant.now().minusSeconds(1));
        service.reapOnce();

        Message again = service.dequeue(queueName).orElseThrow();
        assertEquals(messageId, again.id());
        assertEquals(1, again.redeliveryCount());
        assertFalse(deadLetterExists(messageId));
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

    private static boolean messageExists(UUID messageId) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT 1 FROM messages WHERE id = ?")) {
            statement.setObject(1, messageId);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static boolean deadLetterExists(UUID messageId) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT 1 FROM dead_letters WHERE id = ?")) {
            statement.setObject(1, messageId);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static String deadLetterReason(UUID messageId) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT queue_name, payload, priority, reason FROM dead_letters WHERE id = ?")) {
            statement.setObject(1, messageId);
            try (ResultSet rows = statement.executeQuery()) {
                assertTrue(rows.next());
                assertEquals("give-up", rows.getString("payload"));
                assertEquals(Priority.HIGH.code(), rows.getInt("priority"));
                return rows.getString("reason");
            }
        }
    }
}
