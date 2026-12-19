package queue;


public final class QueueNotFoundException extends RuntimeException {
    public QueueNotFoundException(String name) {
        super("queue does not exist: " + name);
    }
}
