package queue;

public enum Priority {
    HIGH(1),
    MEDIUM(2),
    LOW(3);

    private final int code;

    Priority(int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }
}