package com.fanout.engine.transform;

/**
 * Exception thrown during record transformation.
 */
public class TransformationException extends Exception {
    public TransformationException(String message) {
        super(message);
    }

    public TransformationException(String message, Throwable cause) {
        super(message, cause);
    }
}
