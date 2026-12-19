package queue;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LoadHarnessTest {

    private static HikariDataSource dataSource;

    @BeforeAll
    static void connect() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:5432/keychain");
        config.setUsername("postgres");
        config.setPassword("postgres");
        config.setMaximumPoolSize(16);
        dataSource = new HikariDataSource(config);
    }

    @AfterAll
    static void close() {
        dataSource.close();
    }

    // Verifies that concurrent producers and consumers ack each enqueued message once and print PASS.
    @Test
    void harnessAcksEveryEnqueuedMessageOnce() {
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try {
            LoadHarness.Summary summary = LoadHarness.run(service, 4, 4, 20, 2);
            System.out.println(summary.text());
            assertEquals(80, summary.enqueued());
            assertEquals(80, summary.acked());
            assertEquals(0, summary.duplicates());
            assertEquals(0, summary.missing());
            assertTrue(summary.pass());
        } finally {
            service.close();
        }
    }
}
