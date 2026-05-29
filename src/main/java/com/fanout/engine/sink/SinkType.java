package com.fanout.engine.sink;

/**
 * Types of sinks available for data distribution.
 */
public enum SinkType {
    REST_API("Rest API"),
    GRPC("gRPC"),
    MESSAGE_QUEUE("Message Queue"),
    WIDE_COLUMN_DB("Wide-Column DB");

    private final String displayName;

    SinkType(String displayName) {
        this.displayName = displayName;
    }

    public String getDisplayName() {
        return displayName;
    }
}
