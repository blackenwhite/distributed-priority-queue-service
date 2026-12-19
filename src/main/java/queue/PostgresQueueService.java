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
        String sql = """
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
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.execute();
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
}