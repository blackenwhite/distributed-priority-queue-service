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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

public final class PostgresQueueService implements QueueService, AutoCloseable {

    private final DataSource dataSource;
    private final Duration reaperInterval;
    private final QueueMetrics metrics = new QueueMetrics();

    private volatile boolean reaperRunning;
    private Thread reaper;

    public PostgresQueueService(DataSource dataSource) {
        this(dataSource, Duration.ofSeconds(1));
    }

    public PostgresQueueService(DataSource dataSource, Duration reaperInterval) {
        if (reaperInterval == null || reaperInterval.isZero() || reaperInterval.isNegative()) {
            throw new IllegalArgumentException("reaperInterval must be positive");
        }
        this.dataSource = dataSource;
        this.reaperInterval = reaperInterval;
        ensureQueuesTable();
        ensureMessagesTable();
        ensureDeadLettersTable();
        startReaper();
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
                Queue queue = readQueue(rows);
                metrics.register(queue.name());
                return queue;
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
                metrics.enqueue(queueName);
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
        String sql = "DELETE FROM messages WHERE id = ? RETURNING queue_name";
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setObject(1, messageId);
                try (ResultSet rows = statement.executeQuery()) {
                    String queueName = rows.next() ? rows.getString("queue_name") : null;
                    connection.commit();
                    if (queueName != null) {
                        metrics.acknowledge(queueName);
                    }
                }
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

    void reapOnce() {
        String deleteExpiredSql = """
                DELETE FROM messages
                WHERE id IN (
                    SELECT id
                    FROM messages
                    WHERE in_flight = TRUE
                      AND ttl_expiry IS NOT NULL
                      AND ttl_expiry <= ?
                    ORDER BY ttl_expiry ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 100
                )
                """;
        String moveOrReturnSql = """
                WITH expired AS (
                    SELECT m.id, m.queue_name, m.payload, m.priority, m.redelivery_count, q.retry_limit
                    FROM messages m
                    JOIN queues q ON q.name = m.queue_name
                    WHERE m.in_flight = TRUE
                      AND m.visibility_deadline IS NOT NULL
                      AND m.visibility_deadline <= ?
                      AND (m.ttl_expiry IS NULL OR m.ttl_expiry > ?)
                    ORDER BY m.visibility_deadline ASC
                    FOR UPDATE OF m SKIP LOCKED
                    LIMIT 100
                ),
                moved AS (
                    INSERT INTO dead_letters (id, queue_name, payload, priority, reason, moved_at)
                    SELECT id, queue_name, payload, priority, 'retry_limit_exceeded', ?
                    FROM expired
                    WHERE redelivery_count + 1 >= retry_limit
                    RETURNING id
                ),
                returned AS (
                    UPDATE messages AS m
                SET in_flight = FALSE,
                    visibility_deadline = NULL,
                    redelivery_count = m.redelivery_count + 1
                    FROM expired AS e
                    WHERE m.id = e.id
                      AND e.redelivery_count + 1 < e.retry_limit
                    RETURNING m.id
                )
                DELETE FROM messages AS m
                USING moved
                WHERE m.id = moved.id
                RETURNING m.queue_name
                """;
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                Timestamp now = Timestamp.from(Instant.now());
                try (PreparedStatement deleteStatement = connection.prepareStatement(deleteExpiredSql)) {
                    deleteStatement.setTimestamp(1, now);
                    deleteStatement.executeUpdate();
                }
                List<String> movedQueues = new ArrayList<>();
                try (PreparedStatement moveStatement = connection.prepareStatement(moveOrReturnSql)) {
                    moveStatement.setTimestamp(1, now);
                    moveStatement.setTimestamp(2, now);
                    moveStatement.setTimestamp(3, now);
                    try (ResultSet movedRows = moveStatement.executeQuery()) {
                        while (movedRows.next()) {
                            movedQueues.add(movedRows.getString(1));
                        }
                    }
                }
                connection.commit();
                for (String queueName : movedQueues) {
                    metrics.dlq(queueName);
                }
            } catch (SQLException exception) {
                connection.rollback();
                throw new IllegalStateException("reap failed", exception);
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("reap failed", exception);
        }
    }

    private void ensureDeadLettersTable() {
        String sql = """
                CREATE TABLE IF NOT EXISTS dead_letters (
                    id UUID PRIMARY KEY,
                    queue_name TEXT NOT NULL REFERENCES queues(name),
                    payload TEXT NOT NULL,
                    priority SMALLINT NOT NULL,
                    reason TEXT NOT NULL,
                    moved_at TIMESTAMPTZ NOT NULL
                )
                """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.execute();
        } catch (SQLException exception) {
            throw new IllegalStateException("could not create dead_letters table", exception);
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
        String visibilityIndexSql = """
            CREATE INDEX IF NOT EXISTS idx_messages_visibility
                ON messages (visibility_deadline ASC)
                WHERE in_flight = TRUE AND visibility_deadline IS NOT NULL
            """;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement tableStatement = connection.prepareStatement(tableSql);
             PreparedStatement readyIndexStatement = connection.prepareStatement(readyIndexSql);
             PreparedStatement ttlIndexStatement = connection.prepareStatement(ttlIndexSql);
             PreparedStatement visibilityIndexStatement = connection.prepareStatement(visibilityIndexSql)) {
            tableStatement.execute();
            readyIndexStatement.execute();
            ttlIndexStatement.execute();
            visibilityIndexStatement.execute();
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

    public String metricsText() {
        String gaugeSql = """
                SELECT queue_name,
                       COUNT(*) FILTER (
                           WHERE in_flight = FALSE AND priority = 1
                             AND (ttl_expiry IS NULL OR ttl_expiry > CURRENT_TIMESTAMP)
                       ) AS high_ready,
                       COUNT(*) FILTER (
                           WHERE in_flight = FALSE AND priority = 2
                             AND (ttl_expiry IS NULL OR ttl_expiry > CURRENT_TIMESTAMP)
                       ) AS medium_ready,
                       COUNT(*) FILTER (
                           WHERE in_flight = FALSE AND priority = 3
                             AND (ttl_expiry IS NULL OR ttl_expiry > CURRENT_TIMESTAMP)
                       ) AS low_ready,
                       COUNT(*) FILTER (WHERE in_flight = TRUE) AS in_flight,
                       EXTRACT(EPOCH FROM (
                           CURRENT_TIMESTAMP - MIN(created_at) FILTER (
                               WHERE in_flight = FALSE
                                 AND (ttl_expiry IS NULL OR ttl_expiry > CURRENT_TIMESTAMP)
                           )
                       )) AS oldest_age_seconds
                FROM messages
                GROUP BY queue_name
                """;
        Map<String, long[]> gauges = new HashMap<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(gaugeSql);
             ResultSet rows = statement.executeQuery()) {
            while (rows.next()) {
                gauges.put(rows.getString("queue_name"), new long[] {
                        rows.getLong("high_ready"),
                        rows.getLong("medium_ready"),
                        rows.getLong("low_ready"),
                        rows.getLong("in_flight"),
                        rows.getLong("oldest_age_seconds")
                });
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("metrics failed", exception);
        }

        StringBuilder text = new StringBuilder();
        appendCounter(text, "keychain_enqueues_total", "Messages enqueued, per queue.");
        appendCounter(text, "keychain_acknowledges_total", "Messages acknowledged, per queue.");
        appendCounter(text, "keychain_dlq_moves_total", "Messages moved to the dead-letter table, per queue.");
        appendGauge(text, "keychain_messages_in_flight", "Messages dequeued and not yet acknowledged, per queue.");
        appendGauge(text, "keychain_messages", "Ready messages by priority, per queue.");
        appendGauge(text, "keychain_oldest_message_age_seconds", "Age in seconds of the oldest ready message, per queue.");

        for (String queueName : metrics.queues()) {
            long[] gauge = gauges.getOrDefault(queueName, new long[5]);
            String queueLabel = "{queue=\"" + escapeLabel(queueName) + "\"}";
            text.append("keychain_enqueues_total").append(queueLabel).append(' ').append(metrics.enqueues(queueName)).append('\n');
            text.append("keychain_acknowledges_total").append(queueLabel).append(' ').append(metrics.acknowledges(queueName)).append('\n');
            text.append("keychain_dlq_moves_total").append(queueLabel).append(' ').append(metrics.dlqMoves(queueName)).append('\n');
            text.append("keychain_messages_in_flight").append(queueLabel).append(' ').append(gauge[3]).append('\n');
            text.append("keychain_messages{queue=\"").append(escapeLabel(queueName)).append("\",priority=\"high\"} ").append(gauge[0]).append('\n');
            text.append("keychain_messages{queue=\"").append(escapeLabel(queueName)).append("\",priority=\"medium\"} ").append(gauge[1]).append('\n');
            text.append("keychain_messages{queue=\"").append(escapeLabel(queueName)).append("\",priority=\"low\"} ").append(gauge[2]).append('\n');
            text.append("keychain_oldest_message_age_seconds").append(queueLabel).append(' ').append(gauge[4]).append('\n');
        }
        return text.toString();
    }

    private static void appendCounter(StringBuilder text, String name, String help) {
        text.append("# HELP ").append(name).append(' ').append(help).append('\n');
        text.append("# TYPE ").append(name).append(" counter\n");
    }

    private static void appendGauge(StringBuilder text, String name, String help) {
        text.append("# HELP ").append(name).append(' ').append(help).append('\n');
        text.append("# TYPE ").append(name).append(" gauge\n");
    }

    private static String escapeLabel(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    private void startReaper() {
        reaperRunning = true;
        reaper = Thread.ofVirtual().name("keychain-reaper").start(() -> {
            while (reaperRunning) {
                try {
                    reapOnce();
                    Thread.sleep(reaperInterval);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (RuntimeException ignored) {
                    // One failed sweep must not kill the only reaper.
                }
            }
        });
    }

    @Override
    public void close() {
        reaperRunning = false;
        if (reaper != null) {
            reaper.interrupt();
        }
    }
}