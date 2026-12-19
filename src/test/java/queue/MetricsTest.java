package queue;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;

class MetricsTest {

    private static HikariDataSource dataSource;
    private static final HttpClient HTTP = HttpClient.newHttpClient();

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

    // Verifies that GET /metrics is Prometheus text and the enqueue counter matches the number of enqueues.
    @Test
    void metricsShowsEnqueueCounter() throws Exception {
        String queueName = "metrics-enq-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try (MetricsServer server = new MetricsServer(service)) {
            service.createQueue(queueName, Duration.ofSeconds(30), 3);
            service.enqueue(queueName, "one", Priority.HIGH, null);
            service.enqueue(queueName, "two", Priority.LOW, null);
            String body = scrape(server);
            assertTrue(body.contains("# TYPE keychain_enqueues_total counter"));
            assertTrue(body.contains("# HELP keychain_enqueues_total"));
            assertTrue(body.contains(counter("keychain_enqueues_total", queueName, "2")));
        } finally {
            service.close();
        }
    }

    // Verifies that the acknowledge counter goes up once for a real ack and stays put for a second ack of the same id.
    @Test
    void metricsShowsAcknowledgeCounter() throws Exception {
        String queueName = "metrics-ack-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try (MetricsServer server = new MetricsServer(service)) {
            service.createQueue(queueName, Duration.ofSeconds(30), 3);
            UUID messageId = service.enqueue(queueName, "done", Priority.MEDIUM, null);
            service.acknowledge(messageId);
            service.acknowledge(messageId);
            String body = scrape(server);
            assertTrue(body.contains(counter("keychain_acknowledges_total", queueName, "1")));
        } finally {
            service.close();
        }
    }

    // Verifies that a retry-limit move increments the dead-letter counter by one.
    @Test
    void metricsShowsDlqCounter() throws Exception {
        String queueName = "metrics-dlq-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try (MetricsServer server = new MetricsServer(service)) {
            service.createQueue(queueName, Duration.ofSeconds(30), 1);
            UUID messageId = service.enqueue(queueName, "fail", Priority.HIGH, null);
            service.dequeue(queueName);
            setVisibilityDeadline(messageId, Instant.now().minusSeconds(1));
            service.reapOnce();
            String body = scrape(server);
            assertTrue(body.contains(counter("keychain_dlq_moves_total", queueName, "1")));
        } finally {
            service.close();
        }
    }

    // Verifies that the in-flight gauge, ready counts by priority, and oldest ready age match the rows in Postgres.
    @Test
    void metricsShowsGauges() throws Exception {
        String queueName = "metrics-gauge-" + UUID.randomUUID();
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try (MetricsServer server = new MetricsServer(service)) {
            service.createQueue(queueName, Duration.ofSeconds(30), 3);
            service.enqueue(queueName, "fresh-high", Priority.HIGH, null);
            UUID waiting = service.enqueue(queueName, "old-low", Priority.LOW, null);
            service.dequeue(queueName);
            setCreatedAt(waiting, Instant.now().minusSeconds(120));
            String body = scrape(server);
            assertTrue(body.contains(gauge("keychain_messages_in_flight", queueName, "1")));
            assertTrue(body.contains(priorityGauge(queueName, "high", "0")));
            assertTrue(body.contains(priorityGauge(queueName, "medium", "0")));
            assertTrue(body.contains(priorityGauge(queueName, "low", "1")));
            assertTrue(body.lines().anyMatch(line ->
                    line.startsWith("keychain_oldest_message_age_seconds{queue=\"" + queueName + "\"} ")
                            && ageOf(line) >= 100
                            && ageOf(line) <= 180));
        } finally {
            service.close();
        }
    }

    private static String scrape(MetricsServer server) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + server.port() + "/metrics"))
                .GET()
                .build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString()).body();
    }

    private static String counter(String name, String queueName, String value) {
        return name + "{queue=\"" + queueName + "\"} " + value;
    }

    private static String gauge(String name, String queueName, String value) {
        return name + "{queue=\"" + queueName + "\"} " + value;
    }

    private static String priorityGauge(String queueName, String priority, String value) {
        return "keychain_messages{queue=\"" + queueName + "\",priority=\"" + priority + "\"} " + value;
    }

    private static double ageOf(String line) {
        return Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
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

    private static void setCreatedAt(UUID messageId, Instant createdAt) throws Exception {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "UPDATE messages SET created_at = ? WHERE id = ?")) {
            statement.setTimestamp(1, Timestamp.from(createdAt));
            statement.setObject(2, messageId);
            statement.executeUpdate();
        }
    }
}
