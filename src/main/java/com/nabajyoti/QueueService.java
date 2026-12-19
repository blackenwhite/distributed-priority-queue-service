package com.nabajyoti;

import java.time.Duration;

public interface QueueService {

    Queue createQueue(String name, Duration visibilityTimeout, int retryLimit);
}
