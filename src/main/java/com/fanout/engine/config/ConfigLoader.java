package com.fanout.engine.config;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Loads application configuration from JSON file.
 */
public class ConfigLoader {
    private static final Logger logger = LoggerFactory.getLogger(ConfigLoader.class);
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();

    /**
     * Load configuration from JSON file.
     *
     * @param configPath path to configuration file
     * @return loaded configuration
     * @throws IOException if file cannot be read
     */
    public static ApplicationConfig load(Path configPath) throws IOException {
        if (!Files.exists(configPath)) {
            throw new IOException("Configuration file not found: " + configPath);
        }

        try (FileReader reader = new FileReader(configPath.toFile())) {
            ApplicationConfig config = GSON.fromJson(reader, ApplicationConfig.class);
            
            // Validate configuration
            validate(config);
            
            logger.info("Configuration loaded: {}", config);
            return config;
        } catch (Exception e) {
            logger.error("Failed to load configuration from {}", configPath, e);
            throw new IOException("Failed to load configuration", e);
        }
    }

    private static void validate(ApplicationConfig config) throws IllegalArgumentException {
        if (config == null) {
            throw new IllegalArgumentException("Configuration is null");
        }
        if (config.sourceFile == null || config.sourceFile.isEmpty()) {
            throw new IllegalArgumentException("sourceFile must be specified");
        }
        if (config.sourceFormat == null || config.sourceFormat.isEmpty()) {
            throw new IllegalArgumentException("sourceFormat must be specified");
        }
        if (config.threadPoolSize <= 0) {
            throw new IllegalArgumentException("threadPoolSize must be > 0");
        }
        if (config.queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity must be > 0");
        }
        if (config.sinks == null || config.sinks.isEmpty()) {
            throw new IllegalArgumentException("At least one sink must be configured");
        }
        for (SinkConfig sink : config.sinks) {
            if (sink.name == null || sink.name.isEmpty()) {
                throw new IllegalArgumentException("Sink name must be specified");
            }
            if (sink.type == null || sink.type.isEmpty()) {
                throw new IllegalArgumentException("Sink type must be specified");
            }
            if (sink.rateLimit <= 0) {
                throw new IllegalArgumentException("Sink rateLimit must be > 0");
            }
        }
    }

    /**
     * Create a default configuration.
     *
     * @return default configuration
     */
    public static ApplicationConfig createDefault() {
        ApplicationConfig config = new ApplicationConfig();
        config.sourceFile = "data/input.jsonl";
        config.sourceFormat = "jsonl";
        config.threadPoolSize = Runtime.getRuntime().availableProcessors();
        config.queueCapacity = 10000;
        config.statusUpdateIntervalSeconds = 5;
        config.maxRetries = 3;
        config.sinks = java.util.List.of();
        return config;
    }
}
