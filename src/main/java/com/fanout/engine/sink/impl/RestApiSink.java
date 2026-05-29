package com.fanout.engine.sink.impl;

import com.fanout.engine.model.Record;
import com.fanout.engine.sink.Sink;
import com.fanout.engine.sink.SinkException;
import com.fanout.engine.sink.SinkType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Mock REST API Sink - Simulates an HTTP/2 client sending POST requests.
 */
public class RestApiSink implements Sink {
    private static final Logger logger = LoggerFactory.getLogger(RestApiSink.class);
    private final String name;
    private final String endpoint;
    private final int rateLimit;
    private final AtomicLong recordsProcessed = new AtomicLong(0);
    private final java.util.Random random = new java.util.Random();

    public RestApiSink(String name, String endpoint, int rateLimit) {
        this.name = name;
        this.endpoint = endpoint;
        this.rateLimit = rateLimit;
    }

    @Override
    public boolean send(Record record, byte[] transformedData) throws SinkException {
        try {
            // Simulate REST API call
            String payload = new String(transformedData, java.nio.charset.StandardCharsets.UTF_8);
            
            // Simulate occasional failures
            if (random.nextDouble() < 0.02) { // 2% failure rate
                throw new SinkException("Simulated REST API failure for record: " + record.getId());
            }
            
            logger.debug("[{}] POST {} - Record: {} ({}B)", name, endpoint, record.getId(), transformedData.length);
            recordsProcessed.incrementAndGet();
            return true;
        } catch (Exception e) {
            throw new SinkException("REST API sink error for record " + record.getId(), e);
        }
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public SinkType getType() {
        return SinkType.REST_API;
    }

    @Override
    public int getRateLimit() {
        return rateLimit;
    }

    @Override
    public void close() {
        logger.info("[{}] Closing REST API sink. Processed {} records.", name, recordsProcessed.get());
    }

    public long getRecordsProcessed() {
        return recordsProcessed.get();
    }
}
