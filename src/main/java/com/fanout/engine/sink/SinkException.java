package com.fanout.engine.sink;

/**
 * Exception thrown when a sink operation fails.
 */
public class SinkException extends Exception {
    private final boolean retryable;

    public SinkException(String message) {
        this(message, null, true);
    }

    public SinkException(String message, Throwable cause) {
        this(message, cause, true);
    }

    public SinkException(String message, Throwable cause, boolean retryable) {
        super(message, cause);
        this.retryable = retryable;
    }

    public boolean isRetryable() {
        return retryable;
    }
}
