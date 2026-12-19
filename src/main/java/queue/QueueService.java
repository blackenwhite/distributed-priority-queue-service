package queue;

import java.time.Duration;
import java.util.UUID;

public interface QueueService {

    Queue createQueue(String name, Duration visibilityTimeout, int retryLimit);

    UUID enqueue(String queueName, String payload, Priority priority, Duration ttl);
}
