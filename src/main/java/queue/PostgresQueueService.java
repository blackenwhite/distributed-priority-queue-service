package queue;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

public final class PostgresQueueService implements QueueService {

    private final DataSource dataSource;

    public PostgresQueueService(DataSource dataSource) {
        this.dataSource = dataSource;
        ensureQueuesTable();
        ensureMessagesTable();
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

    @Override
    public UUID enqueue(String queueName, String payload, Priority priority, Duration ttl) {
        UUID messageId = UUID.randomUUID();
        Timestamp ttlExpiry = ttl == null ? null : Timestamp.from(Instant.now().plus(ttl));
        String sql = """
                INSERT INTO messages (id, queue_name, payload, priority, ttl_expiry, created_at, redelivery_count, visibility_deadline, in_flight)
                VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP, 0, NULL, FALSE)
                """;

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, messageId);
                statement.setString(2, queueName);
                statement.setString(3, payload);
                statement.setInt(4, priority.code());
                if (ttlExpiry == null) {
                    statement.setNull(5, Types.TIMESTAMP_WITH_TIMEZONE);
                } else {
                    statement.setTimestamp(5, ttlExpiry);
                }
                statement.executeUpdate();
                connection.commit();
                return messageId;
            } catch (SQLException exception) {
                connection.rollback();
                if ("23503".equals(exception.getSQLState())) {
                    throw new QueueNotFoundException(queueName);
                }
                throw new IllegalStateException("enqueue failed", exception);
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("enqueue failed", exception);
        }
    }

    @Override
    public Optional<Message> dequeue(String queueName) {
        String selectQueueSql = "SELECT visibility_timeout_ms FROM queues WHERE name = ?";
        String purgeExpiredSql = """
                WITH expired AS (
                    SELECT id
                    FROM messages
                    WHERE queue_name = ?
                      AND in_flight = FALSE
                      AND ttl_expiry IS NOT NULL
                      AND ttl_expiry <= ?
                    ORDER BY ttl_expiry ASC
                    LIMIT 100
                    FOR UPDATE SKIP LOCKED
                )
                DELETE FROM messages m
                USING expired
                WHERE m.id = expired.id
                """;
        String claimSql = """
                WITH claimed AS (
                    SELECT id
                    FROM messages
                    WHERE queue_name = ?
                      AND in_flight = FALSE
                      AND (ttl_expiry IS NULL OR ttl_expiry > ?)
                    ORDER BY priority ASC, seq ASC
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE messages m
                SET in_flight = TRUE,
                    visibility_deadline = ?
                FROM claimed
                WHERE m.id = claimed.id
                RETURNING m.id, m.queue_name, m.payload, m.priority, m.ttl_expiry, m.created_at, m.redelivery_count, m.visibility_deadline
                """;

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                long visibilityTimeoutMs;
                try (PreparedStatement queueStatement = connection.prepareStatement(selectQueueSql)) {
                    queueStatement.setString(1, queueName);
                    try (ResultSet queueRows = queueStatement.executeQuery()) {
                        if (!queueRows.next()) {
                            connection.rollback();
                            throw new QueueNotFoundException(queueName);
                        }
                        visibilityTimeoutMs = queueRows.getLong("visibility_timeout_ms");
                    }
                }

                Instant now = Instant.now();
                Timestamp nowTimestamp = Timestamp.from(now);
                Timestamp visibilityDeadline = Timestamp.from(now.plusMillis(visibilityTimeoutMs));

                try (PreparedStatement purgeStatement = connection.prepareStatement(purgeExpiredSql)) {
                    purgeStatement.setString(1, queueName);
                    purgeStatement.setTimestamp(2, nowTimestamp);
                    purgeStatement.executeUpdate();
                }

                try (PreparedStatement claimStatement = connection.prepareStatement(claimSql)) {
                    claimStatement.setString(1, queueName);
                    claimStatement.setTimestamp(2, nowTimestamp);
                    claimStatement.setTimestamp(3, visibilityDeadline);
                    try (ResultSet rows = claimStatement.executeQuery()) {
                        if (!rows.next()) {
                            connection.commit();
                            return Optional.empty();
                        }
                        Message message = readMessage(rows);
                        connection.commit();
                        return Optional.of(message);
                    }
                }
            } catch (SQLException exception) {
                connection.rollback();
                throw new IllegalStateException("dequeue failed", exception);
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("dequeue failed", exception);
        }
    }

    @Override
    public void acknowledge(UUID messageId) {
        String sql = "DELETE FROM messages WHERE id = ?";
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, messageId);
                statement.executeUpdate();
                connection.commit();
            } catch (SQLException exception) {
                connection.rollback();
                throw new IllegalStateException("acknowledge failed", exception);
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("acknowledge failed", exception);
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

    private void ensureMessagesTable() {
        String tableSql = """
                CREATE TABLE IF NOT EXISTS messages (
                    id UUID PRIMARY KEY,
                    queue_name TEXT NOT NULL REFERENCES queues(name),
                    payload TEXT NOT NULL,
                    priority SMALLINT NOT NULL,
                    ttl_expiry TIMESTAMPTZ,
                    created_at TIMESTAMPTZ NOT NULL,
                    redelivery_count INTEGER NOT NULL DEFAULT 0,
                    visibility_deadline TIMESTAMPTZ,
                    in_flight BOOLEAN NOT NULL DEFAULT FALSE,
                    seq BIGINT GENERATED ALWAYS AS IDENTITY
                )
                """;
        String readyIndexSql = """
                CREATE INDEX IF NOT EXISTS idx_messages_ready
                    ON messages (queue_name, priority ASC, seq ASC)
                    WHERE in_flight = FALSE
                """;
        String ttlIndexSql = """
                CREATE INDEX IF NOT EXISTS idx_messages_ttl_expiry
                    ON messages (queue_name, ttl_expiry ASC)
                    WHERE in_flight = FALSE AND ttl_expiry IS NOT NULL
                """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement tableStatement = connection.prepareStatement(tableSql);
             PreparedStatement readyIndexStatement = connection.prepareStatement(readyIndexSql);
             PreparedStatement ttlIndexStatement = connection.prepareStatement(ttlIndexSql)) {
            tableStatement.execute();
            readyIndexStatement.execute();
            ttlIndexStatement.execute();
        } catch (SQLException exception) {
            throw new IllegalStateException("could not create messages table", exception);
        }
    }

    private static Queue readQueue(ResultSet rows) throws SQLException {
        return new Queue(
                rows.getString("name"),
                Duration.ofMillis(rows.getLong("visibility_timeout_ms")),
                rows.getInt("retry_limit"),
                rows.getObject("created_at", OffsetDateTime.class).toInstant());
    }

    private static Message readMessage(ResultSet rows) throws SQLException{
        OffsetDateTime ttlExpiry = rows.getObject("ttl_expiry", OffsetDateTime.class);
        return new Message(
                rows.getObject("id", UUID.class),
                rows.getString("queue_name"),
                rows.getString("payload"),
                Priority.fromCode(rows.getInt("priority")),
                ttlExpiry == null ? null : ttlExpiry.toInstant(),
                rows.getObject("created_at", OffsetDateTime.class).toInstant(),
                rows.getInt("redelivery_count"),
                rows.getObject("visibility_deadline", OffsetDateTime.class).toInstant());
    }
}