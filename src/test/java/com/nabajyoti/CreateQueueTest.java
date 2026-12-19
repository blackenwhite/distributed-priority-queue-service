package com.nabajyoti;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import queue.DuplicateQueueException;
import queue.PostgresQueueService;
import queue.Queue;
import queue.QueueService;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CreateQueueTest {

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

    @Test
    void createQueuePersistsTheRow() throws Exception {
        String name = "orders-" + UUID.randomUUID();
        Duration visibilityTimeout = Duration.ofSeconds(30);
        int retryLimit = 5;
        QueueService service = new PostgresQueueService(dataSource);

        Queue created = service.createQueue(name, visibilityTimeout, retryLimit);

        assertEquals(name, created.name());
        assertEquals(visibilityTimeout, created.visibilityTimeout());
        assertEquals(retryLimit, created.retryLimit());

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT name, visibility_timeout_ms, retry_limit, created_at FROM queues WHERE name = ?")) {
            statement.setString(1, name);
            try (ResultSet rows = statement.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(name, rows.getString("name"));
                assertEquals(visibilityTimeout.toMillis(), rows.getLong("visibility_timeout_ms"));
                assertEquals(retryLimit, rows.getInt("retry_limit"));
                assertTrue(rows.getTimestamp("created_at") != null);
            }
        }
    }

    @Test
    void duplicateQueueNameIsRejected() throws Exception {
        String name = "billing-" + UUID.randomUUID();
        QueueService service = new PostgresQueueService(dataSource);
        service.createQueue(name, Duration.ofSeconds(10), 3);

        assertThrows(DuplicateQueueException.class,
                () -> service.createQueue(name, Duration.ofSeconds(10), 3));

        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT COUNT(*) FROM queues WHERE name = ?")) {
            statement.setString(1, name);
            try (ResultSet rows = statement.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(1, rows.getInt(1));
            }
        }
    }
}
