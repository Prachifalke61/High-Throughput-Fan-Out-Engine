package com.fanout.engine.sink;

import com.fanout.engine.model.Record;

/**
 * Interface for all sinks that receive transformed records.
 */
public interface Sink {
    /**
     * Send a record to this sink.
     *
     * @param record the record to send
     * @param transformedData the transformed data as bytes
     * @return true if successful, false otherwise
     * @throws SinkException if sink operation fails
     */
    boolean send(Record record, byte[] transformedData) throws SinkException;

    /**
     * Get the name of this sink.
     *
     * @return sink name
     */
    String getName();

    /**
     * Get the sink type.
     *
     * @return sink type
     */
    SinkType getType();

    /**
     * Get the rate limit for this sink (records per second).
     *
     * @return rate limit
     */
    int getRateLimit();

    /**
     * Close/cleanup resources.
     */
    void close();
}
