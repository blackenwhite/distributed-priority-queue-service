package queue;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

public interface QueueService {

    Queue createQueue(String name, Duration visibilityTimeout, int retryLimit);

    UUID enqueue(String queueName, String payload, Priority priority, Duration ttl);

    Optional<Message> dequeue(String queueName);

    void acknowledge(UUID messageId);
}