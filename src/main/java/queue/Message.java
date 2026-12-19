package queue;

import java.time.Instant;
import java.util.UUID;

public record Message(
        UUID id,
        String queueName,
        String payload,
        Priority priority,
        Instant ttlExpiry,
        Instant createdAt,
        int redeliveryCount,
        Instant visibilityDeadline) {
}