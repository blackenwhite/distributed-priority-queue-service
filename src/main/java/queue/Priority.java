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

    public static Priority fromCode(int code) {
        return switch (code) {
            case 1 -> HIGH;
            case 2 -> MEDIUM;
            case 3 -> LOW;
            default -> throw new IllegalArgumentException("unknown priority code: " + code);
        };
    }
}