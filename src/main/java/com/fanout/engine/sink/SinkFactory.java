package com.fanout.engine.sink;

import com.fanout.engine.sink.impl.GrpcSink;
import com.fanout.engine.sink.impl.MessageQueueSink;
import com.fanout.engine.sink.impl.RestApiSink;
import com.fanout.engine.sink.impl.WideColumnDbSink;

import java.util.ArrayList;
import java.util.List;

/**
 * Factory for creating Sink instances.
 * Implements the Factory pattern for extensibility.
 */
public class SinkFactory {
    private final List<Sink> sinks = new ArrayList<>();

    /**
     * Create a REST API sink.
     *
     * @param name unique identifier
     * @param endpoint REST endpoint
     * @param rateLimit records per second
     * @return created sink
     */
    public Sink createRestApiSink(String name, String endpoint, int rateLimit) {
        Sink sink = new RestApiSink(name, endpoint, rateLimit);
        sinks.add(sink);
        return sink;
    }

    /**
     * Create a gRPC sink.
     *
     * @param name unique identifier
     * @param host gRPC server host
     * @param port gRPC server port
     * @param rateLimit records per second
     * @return created sink
     */
    public Sink createGrpcSink(String name, String host, int port, int rateLimit) {
        Sink sink = new GrpcSink(name, host, port, rateLimit);
        sinks.add(sink);
        return sink;
    }

    /**
     * Create a Message Queue sink.
     *
     * @param name unique identifier
     * @param broker broker address
     * @param topic topic name
     * @param rateLimit records per second
     * @return created sink
     */
    public Sink createMessageQueueSink(String name, String broker, String topic, int rateLimit) {
        Sink sink = new MessageQueueSink(name, broker, topic, rateLimit);
        sinks.add(sink);
        return sink;
    }

    /**
     * Create a Wide-Column DB sink.
     *
     * @param name unique identifier
     * @param database database name
     * @param table table name
     * @param rateLimit records per second
     * @return created sink
     */
    public Sink createWideColumnDbSink(String name, String database, String table, int rateLimit) {
        Sink sink = new WideColumnDbSink(name, database, table, rateLimit);
        sinks.add(sink);
        return sink;
    }

    /**
     * Register a custom sink.
     *
     * @param sink the sink instance
     */
    public void registerSink(Sink sink) {
        sinks.add(sink);
    }

    /**
     * Get all registered sinks.
     *
     * @return list of sinks
     */
    public List<Sink> getAllSinks() {
        return new ArrayList<>(sinks);
    }

    /**
     * Close all sinks.
     */
    public void closeAll() {
        for (Sink sink : sinks) {
            try {
                sink.close();
            } catch (Exception e) {
                System.err.println("Error closing sink " + sink.getName() + ": " + e.getMessage());
            }
        }
    }
}
