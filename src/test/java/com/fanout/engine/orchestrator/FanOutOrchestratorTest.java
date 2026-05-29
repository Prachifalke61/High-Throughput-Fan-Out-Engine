package com.fanout.engine.orchestrator;

import com.fanout.engine.config.ApplicationConfig;
import com.fanout.engine.config.SinkConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for FanOutOrchestrator.
 */
public class FanOutOrchestratorTest {
    private Path testDataPath;
    private ApplicationConfig config;
    

    @BeforeEach
    public void setUp() throws Exception {
        // Create test data file
        testDataPath = Files.createTempFile("test-data", ".jsonl");
        String testData = "{\"id\": \"1\", \"name\": \"Test1\"}\n" +
                          "{\"id\": \"2\", \"name\": \"Test2\"}\n" +
                          "{\"id\": \"3\", \"name\": \"Test3\"}\n";
        Files.write(testDataPath, testData.getBytes());

        // Create config
        config = new ApplicationConfig();
        config.sourceFile =
            Paths.get("src/main/resources/test-data-1000-rows.csv")
                .toAbsolutePath()
                .toString();

        config.sourceFormat = "csv";
        config.threadPoolSize = 2;
        config.queueCapacity = 100;
        config.statusUpdateIntervalSeconds = 1;
        config.maxRetries = 3;

        // Configure a single sink
        SinkConfig sinkConfig = new SinkConfig();
        sinkConfig.name = "test-sink";
        sinkConfig.type = "REST_API";
        sinkConfig.format = "json";
        sinkConfig.rateLimit = 50;
        sinkConfig.properties = new HashMap<>();
        sinkConfig.properties.put("endpoint", "http://localhost:8080/test");

        config.sinks = List.of(sinkConfig);
    }

    @Test
    public void testOrchestratorInitialization() {
        FanOutOrchestrator orchestrator = new FanOutOrchestrator(config);
        assertNotNull(orchestrator);
    }

@Test
public void testOrchestratorDoubleRun() throws Exception {
    FanOutOrchestrator orchestrator = new FanOutOrchestrator(config);

    orchestrator.run(); // first run OK

    assertThrows(IllegalStateException.class, () -> {
        try {
            orchestrator.run(); // second run should throw IllegalStateException
        } catch (IllegalStateException e) {
            throw e; // rethrow so assertThrows can catch it ✅
        } catch (Exception e) {
            fail("Unexpected exception type: " + e);
        }
    });
}


    @Test
    public void testConfigValidation() {
        ApplicationConfig invalidConfig = new ApplicationConfig();
        invalidConfig.sourceFile = "";
        invalidConfig.sourceFormat = "jsonl";
        invalidConfig.threadPoolSize = 2;
        invalidConfig.queueCapacity = 100;
        invalidConfig.statusUpdateIntervalSeconds = 5;
        invalidConfig.maxRetries = 3;
        invalidConfig.sinks = List.of();

        assertThrows(Exception.class, () -> {
            new FanOutOrchestrator(invalidConfig);
        });
    }
}
