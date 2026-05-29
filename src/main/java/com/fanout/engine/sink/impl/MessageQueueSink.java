package com.fanout.engine.sink.impl;

import com.fanout.engine.model.Record;
import com.fanout.engine.sink.Sink;
import com.fanout.engine.sink.SinkException;
import com.fanout.engine.sink.SinkType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Mock Message Queue Sink - Simulates publishing to a topic (e.g., Kafka/RabbitMQ).
 */
public class MessageQueueSink implements Sink {
    private static final Logger logger = LoggerFactory.getLogger(MessageQueueSink.class);
    private final String name;
    private final String broker;
    private final String topic;
    private final int rateLimit;
    private final AtomicLong recordsProcessed = new AtomicLong(0);
    private final java.util.Random random = new java.util.Random();

    public MessageQueueSink(String name, String broker, String topic, int rateLimit) {
        this.name = name;
        this.broker = broker;
        this.topic = topic;
        this.rateLimit = rateLimit;
    }

    @Override
    public boolean send(Record record, byte[] transformedData) throws SinkException {
        try {
            // Simulate message queue publish
            // Simulate occasional failures
            if (random.nextDouble() < 0.01) { // 1% failure rate
                throw new SinkException("Simulated MessageQueue failure for record: " + record.getId());
            }
            
            logger.debug("[{}] Publish {} -> {} - Record: {} ({}B)", name, broker, topic, record.getId(), transformedData.length);
            recordsProcessed.incrementAndGet();
            return true;
        } catch (Exception e) {
            throw new SinkException("MessageQueue sink error for record " + record.getId(), e);
        }
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public SinkType getType() {
        return SinkType.MESSAGE_QUEUE;
    }

    @Override
    public int getRateLimit() {
        return rateLimit;
    }

    @Override
    public void close() {
        logger.info("[{}] Closing MessageQueue sink. Published {} records to {}", name, recordsProcessed.get(), topic);
    }

    public long getRecordsProcessed() {
        return recordsProcessed.get();
    }
}
