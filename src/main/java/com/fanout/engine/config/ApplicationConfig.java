package com.fanout.engine.config;

import java.util.List;

/**
 * Main application configuration.
 */
public class ApplicationConfig {
    public String sourceFile;
    public String sourceFormat;
    public int threadPoolSize;
    public int queueCapacity;
    public int statusUpdateIntervalSeconds;
    public int maxRetries;
    public List<SinkConfig> sinks;

    @Override
    public String toString() {
        return "ApplicationConfig{" +
                "sourceFile='" + sourceFile + '\'' +
                ", sourceFormat='" + sourceFormat + '\'' +
                ", threadPoolSize=" + threadPoolSize +
                ", queueCapacity=" + queueCapacity +
                ", statusUpdateIntervalSeconds=" + statusUpdateIntervalSeconds +
                ", maxRetries=" + maxRetries +
                ", sinks=" + (sinks != null ? sinks.size() : 0) +
                '}';
    }
}
