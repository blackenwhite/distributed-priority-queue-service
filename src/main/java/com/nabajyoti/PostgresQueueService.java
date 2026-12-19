package com.nabajyoti;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;

public final class PostgresQueueService implements QueueService {

    private final DataSource dataSource;

    public PostgresQueueService(DataSource dataSource) {
        this.dataSource = dataSource;
        ensureQueuesTable();
    }

    @Override
    public Queue createQueue(String name, Duration visibilityTimeout, int retryLimit) {
        String sql = """
                INSERT INTO queues (name, visibility_timeout_ms, retry_limit, created_at)
                VALUES (?, ?, ?, CURRENT_TIMESTAMP)
                RETURNING name, visibility_timeout_ms, retry_limit, created_at
                """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, name);
            statement.setLong(2, visibilityTimeout.toMillis());
            statement.setInt(3, retryLimit);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("insert returned no row");
                }
                return readQueue(rows);
            }
        } catch (SQLException exception) {
            if ("23505".equals(exception.getSQLState())) {
                throw new DuplicateQueueException(name);
            }
            throw new IllegalStateException("createQueue failed", exception);
        }
    }

    private void ensureQueuesTable() {
        String sql = """
                CREATE TABLE IF NOT EXISTS queues (
                    name TEXT PRIMARY KEY,
                    visibility_timeout_ms BIGINT NOT NULL,
                    retry_limit INTEGER NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL
                )
                """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.execute();
        } catch (SQLException exception) {
            throw new IllegalStateException("could not create queues table", exception);
        }
    }

    private static Queue readQueue(ResultSet rows) throws SQLException {
        return new Queue(
                rows.getString("name"),
                Duration.ofMillis(rows.getLong("visibility_timeout_ms")),
                rows.getInt("retry_limit"),
                rows.getObject("created_at", OffsetDateTime.class).toInstant());
    }
}
