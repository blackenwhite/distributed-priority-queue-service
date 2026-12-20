// Baseline commit: 625fc89c59fbd908801a4f7a1908b08e31216bf1
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import queue.LoadHarness;
import queue.PostgresQueueService;

public class WarmProbe {
    public static void main(String[] args) {
        int poolSize = Integer.parseInt(args[0]);
        int producers = Integer.parseInt(args[1]);
        int consumers = Integer.parseInt(args[2]);
        int perProducer = Integer.parseInt(args[3]);
        int queueCount = Integer.parseInt(args[4]);
        int passes = Integer.parseInt(args[5]);
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:5432/keychain");
        config.setUsername("postgres");
        config.setPassword("postgres");
        config.setMaximumPoolSize(poolSize);
        HikariDataSource dataSource = new HikariDataSource(config);
        PostgresQueueService service = new PostgresQueueService(dataSource);
        try {
            for (int pass = 1; pass <= passes; pass++) {
                LoadHarness.Summary summary = LoadHarness.run(
                        service, producers, consumers, perProducer, queueCount, poolSize, java.time.Duration.ofSeconds(180));
                System.out.println("pass=" + pass + " " + summary.text());
            }
        } finally {
            service.close();
            dataSource.close();
        }
    }
}
