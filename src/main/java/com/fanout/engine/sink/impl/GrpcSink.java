package com.fanout.engine.sink.impl;

import com.fanout.engine.model.Record;
import com.fanout.engine.sink.Sink;
import com.fanout.engine.sink.SinkException;
import com.fanout.engine.sink.SinkType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Mock gRPC Sink - Simulates a bi-directional or unary streaming gRPC client.
 */
public class GrpcSink implements Sink {
    private static final Logger logger = LoggerFactory.getLogger(GrpcSink.class);
    private final String name;
    private final String host;
    private final int port;
    private final int rateLimit;
    private final AtomicLong recordsProcessed = new AtomicLong(0);
    private final java.util.Random random = new java.util.Random();

    public GrpcSink(String name, String host, int port, int rateLimit) {
        this.name = name;
        this.host = host;
        this.port = port;
        this.rateLimit = rateLimit;
    }

    @Override
    public boolean send(Record record, byte[] transformedData) throws SinkException {
        try {
            // Simulate gRPC call
            // Simulate occasional failures
            if (random.nextDouble() < 0.015) { // 1.5% failure rate
                throw new SinkException("Simulated gRPC failure for record: " + record.getId());
            }
            
            logger.debug("[{}] gRPC {}:{} - Stream record: {} ({}B)", name, host, port, record.getId(), transformedData.length);
            recordsProcessed.incrementAndGet();
            return true;
        } catch (Exception e) {
            throw new SinkException("gRPC sink error for record " + record.getId(), e);
        }
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public SinkType getType() {
        return SinkType.GRPC;
    }

    @Override
    public int getRateLimit() {
        return rateLimit;
    }

    @Override
    public void close() {
        logger.info("[{}] Closing gRPC sink at {}:{}. Processed {} records.", name, host, port, recordsProcessed.get());
    }

    public long getRecordsProcessed() {
        return recordsProcessed.get();
    }
}
