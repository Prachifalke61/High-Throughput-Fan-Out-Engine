package com.fanout.engine.model;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Represents a data record from the source file.
 * Immutable representation of record with schema.
 */
public class Record {
    private final String id;
    private final Map<String, Object> data;
    private final long timestamp;
    private final int retryCount;

    public Record(String id, Map<String, Object> data) {
        this(id, data, System.currentTimeMillis(), 0);
    }

    private Record(String id, Map<String, Object> data, long timestamp, int retryCount) {
        this.id = Objects.requireNonNull(id, "Record ID cannot be null");
        this.data = new HashMap<>(Objects.requireNonNull(data, "Data cannot be null"));
        this.timestamp = timestamp;
        this.retryCount = retryCount;
    }

    public String getId() {
        return id;
    }

    public Map<String, Object> getData() {
        return new HashMap<>(data);
    }

    public Object get(String key) {
        return data.get(key);
    }

    public long getTimestamp() {
        return timestamp;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public Record withIncrementedRetry() {
        return new Record(this.id, this.data, this.timestamp, this.retryCount + 1);
    }

    @Override
    public String toString() {
        return "Record{" +
                "id='" + id + '\'' +
                ", dataSize=" + data.size() +
                ", retryCount=" + retryCount +
                '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Record record = (Record) o;
        return Objects.equals(id, record.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id);
    }
}
