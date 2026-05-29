package com.fanout.engine.config;

/**
 * Configuration for a sink.
 */
public class SinkConfig {
    public String name;
    public String type;
    public String format;
    public int rateLimit;
    public java.util.Map<String, Object> properties;

    @Override
    public String toString() {
        return "SinkConfig{" +
                "name='" + name + '\'' +
                ", type='" + type + '\'' +
                ", format='" + format + '\'' +
                ", rateLimit=" + rateLimit +
                '}';
    }
}
