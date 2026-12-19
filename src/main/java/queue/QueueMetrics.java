package queue;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

final class QueueMetrics {

    private final ConcurrentHashMap<String, LongAdder> enqueues = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, LongAdder> acknowledges = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, LongAdder> dlqMoves = new ConcurrentHashMap<>();

    void register(String queueName) {
        enqueues.computeIfAbsent(queueName, ignored -> new LongAdder());
        acknowledges.computeIfAbsent(queueName, ignored -> new LongAdder());
        dlqMoves.computeIfAbsent(queueName, ignored -> new LongAdder());
    }

    void enqueue(String queueName) {
        register(queueName);
        enqueues.get(queueName).increment();
    }

    void acknowledge(String queueName) {
        register(queueName);
        acknowledges.get(queueName).increment();
    }

    void dlq(String queueName) {
        register(queueName);
        dlqMoves.get(queueName).increment();
    }

    Set<String> queues() {
        return Set.copyOf(enqueues.keySet());
    }

    long enqueues(String queueName) {
        return value(enqueues, queueName);
    }

    long acknowledges(String queueName) {
        return value(acknowledges, queueName);
    }

    long dlqMoves(String queueName) {
        return value(dlqMoves, queueName);
    }

    private static long value(ConcurrentHashMap<String, LongAdder> counters, String queueName) {
        LongAdder adder = counters.get(queueName);
        return adder == null ? 0 : adder.sum();
    }
}
