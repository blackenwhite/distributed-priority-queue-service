package com.nabajyoti;

import java.time.Duration;
import java.time.Instant;

public record Queue(String name, Duration visibilityTimeout, int retryLimit, Instant createdAt) {
}
