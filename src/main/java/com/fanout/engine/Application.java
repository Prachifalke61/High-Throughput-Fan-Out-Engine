package com.fanout.engine;

import com.fanout.engine.config.ApplicationConfig;
import com.fanout.engine.config.ConfigLoader;
import com.fanout.engine.orchestrator.FanOutOrchestrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Main entry point for the Distributed Data Fan-Out & Transformation Engine.
 */
public class Application {
    private static final Logger logger = LoggerFactory.getLogger(Application.class);

    public static void main(String[] args) {
        try {
            logger.info("Starting Distributed Data Fan-Out & Transformation Engine");

            // Load configuration
            Path configPath = args.length > 0 ? Paths.get(args[0]) : Paths.get("config.json");
            ApplicationConfig config = ConfigLoader.load(configPath);

            logger.info("Configuration loaded: {}", config);

            // Create and run orchestrator
            FanOutOrchestrator orchestrator = new FanOutOrchestrator(config);
            orchestrator.run();

            logger.info("Engine completed successfully");
        } catch (Exception e) {
            logger.error("Engine failed with error", e);
            System.exit(1);
        }
    }
}
