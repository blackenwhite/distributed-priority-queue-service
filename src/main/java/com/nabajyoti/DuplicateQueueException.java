package com.nabajyoti;

public final class DuplicateQueueException extends RuntimeException {

    public DuplicateQueueException(String name) {
        super("queue already exists: " + name);
    }
}
