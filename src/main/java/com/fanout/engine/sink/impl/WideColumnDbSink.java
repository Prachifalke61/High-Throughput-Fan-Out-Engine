package com.fanout.engine.sink.impl;

import com.fanout.engine.model.Record;
import com.fanout.engine.sink.Sink;
import com.fanout.engine.sink.SinkException;
import com.fanout.engine.sink.SinkType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Mock Wide-Column DB Sink - Simulates an asynchronous UPSERT to a Cassandra-like table.
 */
public class WideColumnDbSink implements Sink {
    private static final Logger logger = LoggerFactory.getLogger(WideColumnDbSink.class);
    private final String name;
    private final String database;
    private final String table;
    private final int rateLimit;
    private final AtomicLong recordsProcessed = new AtomicLong(0);
    private final java.util.Random random = new java.util.Random();

    public WideColumnDbSink(String name, String database, String table, int rateLimit) {
        this.name = name;
        this.database = database;
        this.table = table;
        this.rateLimit = rateLimit;
    }

    @Override
    public boolean send(Record record, byte[] transformedData) throws SinkException {
        try {
            // Simulate database UPSERT
            // Simulate occasional failures
            if (random.nextDouble() < 0.008) { // 0.8% failure rate
                throw new SinkException("Simulated DB failure for record: " + record.getId());
            }
            
            logger.debug("[{}] UPSERT {}.{} - Record: {} ({}B)", name, database, table, record.getId(), transformedData.length);
            recordsProcessed.incrementAndGet();
            return true;
        } catch (Exception e) {
            throw new SinkException("Wide-Column DB sink error for record " + record.getId(), e);
        }
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public SinkType getType() {
        return SinkType.WIDE_COLUMN_DB;
    }

    @Override
    public int getRateLimit() {
        return rateLimit;
    }

    @Override
    public void close() {
        logger.info("[{}] Closing Wide-Column DB sink. Upserted {} records to {}.{}", name, recordsProcessed.get(), database, table);
    }

    public long getRecordsProcessed() {
        return recordsProcessed.get();
    }
}
