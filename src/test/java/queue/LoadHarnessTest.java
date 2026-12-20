package queue;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    @Test
    void percentileUsesNearestRankOnSortedNanos() {
        long[] oneMillisecond = {1_000_000L};
        assertEquals(1.0, LoadHarness.percentileMs(oneMillisecond, 50));
        assertEquals(1.0, LoadHarness.percentileMs(oneMillisecond, 99));
        long[] five = {1_000_000L, 2_000_000L, 3_000_000L, 4_000_000L, 5_000_000L};
        assertEquals(3.0, LoadHarness.percentileMs(five, 50));
        assertEquals(5.0, LoadHarness.percentileMs(five, 95));
        assertTrue(Double.isNaN(LoadHarness.percentileMs(new long[0], 95)));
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
            assertEquals(0, summary.errors());
            assertFalse(summary.timedOut());
            assertTrue(summary.dequeueCalls() >= summary.acked());
            assertTrue(summary.text().contains("errors=0"));
            assertTrue(summary.text().contains("enqueueP95Ms="));
            assertTrue(summary.text().contains("dequeueP95Ms="));
            assertTrue(summary.text().contains("ackP95Ms="));
            assertTrue(summary.text().contains("poolSize=-1"));
            assertTrue(summary.pass());
        } finally {
            service.close();
        }
    }
}
