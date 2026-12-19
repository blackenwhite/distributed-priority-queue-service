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
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AcknowledgeTest {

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

    // Verifies that acknowledging a dequeued message permanently removes it so a later dequeue does not return it.
    @Test
    void acknowledgeRemovesMessageSoLaterDequeueIsEmpty() throws Exception {
        String queueName = "ack-gone-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        UUID messageId = service.enqueue(queueName, "process-once", Priority.HIGH, null);
        Optional<Message> claimed = service.dequeue(queueName);
        assertTrue(claimed.isPresent());
        assertEquals(messageId, claimed.get().id());

        service.acknowledge(messageId);

        assertTrue(service.dequeue(queueName).isEmpty());

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT 1 FROM messages WHERE id = ?")) {
            statement.setObject(1, messageId);
            try (ResultSet rows = statement.executeQuery()) {
                assertFalse(rows.next());
            }
        }
    }

    // Verifies that acknowledging an unknown message ID is a safe no-op and does not throw.
    @Test
    void acknowledgeUnknownIdIsNoOp() {
        QueueService service = new PostgresQueueService(dataSource);
        assertDoesNotThrow(() -> service.acknowledge(UUID.randomUUID()));
    }

    // Verifies that acknowledging an already-acknowledged message ID is a safe no-op and does not throw.
    @Test
    void acknowledgeAlreadyAckedIdIsNoOp() {
        String queueName = "ack-twice-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        UUID messageId = service.enqueue(queueName, "ack-me-twice", Priority.MEDIUM, null);
        assertEquals(messageId, service.dequeue(queueName).orElseThrow().id());

        service.acknowledge(messageId);
        assertDoesNotThrow(() -> service.acknowledge(messageId));
        assertTrue(service.dequeue(queueName).isEmpty());
    }

    // Verifies that acknowledging a ready (never dequeued) message also deletes it permanently.
    @Test
    void acknowledgeReadyMessageDeletesItWithoutDequeue() throws Exception {
        String queueName = "ack-ready-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(queueName, Duration.ofSeconds(30), 3);

        UUID messageId = service.enqueue(queueName, "delete-while-ready", Priority.LOW, null);
        service.acknowledge(messageId);

        assertTrue(service.dequeue(queueName).isEmpty());

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT 1 FROM messages WHERE id = ?")) {
            statement.setObject(1, messageId);
            try (ResultSet rows = statement.executeQuery()) {
                assertFalse(rows.next());
            }
        }
    }
}