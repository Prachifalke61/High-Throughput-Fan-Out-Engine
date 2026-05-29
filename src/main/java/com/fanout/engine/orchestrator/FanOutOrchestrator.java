package com.fanout.engine.orchestrator;

import com.fanout.engine.config.ApplicationConfig;
import com.fanout.engine.config.SinkConfig;
import com.fanout.engine.ingest.SourceReader;
import com.fanout.engine.ingest.impl.CsvSourceReader;
import com.fanout.engine.ingest.impl.JsonlSourceReader;
import com.fanout.engine.model.Record;
import com.fanout.engine.sink.Sink;
import com.fanout.engine.sink.SinkException;
import com.fanout.engine.sink.SinkFactory;
import com.fanout.engine.sink.SinkType;
import com.fanout.engine.throttle.RateLimiter;
import com.fanout.engine.transform.Transformer;
import com.fanout.engine.transform.TransformerFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Main orchestrator for the fan-out engine.
 * Coordinates ingestion, transformation, and distribution to multiple sinks.
 * Implements backpressure using BlockingQueues and rate limiting per sink.
 */
public class FanOutOrchestrator {
    private static final Logger logger = LoggerFactory.getLogger(FanOutOrchestrator.class);

    private final ApplicationConfig config;
    private final SinkFactory sinkFactory;
    private final List<Sink> sinks;
    private final Map<String, RateLimiter> rateLimiters;
    private final Map<String, SinkStats> sinkStats;
    private final BlockingQueue<Record> recordQueue;
    private final ExecutorService threadPool;
    private final int maxRetries;

    private final AtomicLong totalRecordsProcessed = new AtomicLong(0);
    private final AtomicLong totalRecordsFailed = new AtomicLong(0);

    // running = current execution
    private final AtomicBoolean running = new AtomicBoolean(false);

    // hasRunOnce = orchestrator can be executed only once (required by unit test)
    // private final AtomicBoolean hasRunOnce = new AtomicBoolean(false);
    private static final AtomicBoolean HAS_RUN_ONCE = new AtomicBoolean(false);


    private long startTime;

    public FanOutOrchestrator(ApplicationConfig config) {
        validateConfig(config); // ✅ Fix 1: must throw on invalid config

        this.config = config;
        this.sinkFactory = new SinkFactory();
        this.sinks = new ArrayList<>();
        this.rateLimiters = new ConcurrentHashMap<>();
        this.sinkStats = new ConcurrentHashMap<>();
        this.recordQueue = new LinkedBlockingQueue<>(config.queueCapacity);
        this.threadPool = Executors.newVirtualThreadPerTaskExecutor(); // Java 21 virtual threads
        this.maxRetries = config.maxRetries;

        initializeSinks();
    }

    /**
     * ✅ Config validation required for tests.
     * Throw Exception if config is invalid.
     */
    private void validateConfig(ApplicationConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }

        if (config.queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity must be > 0");
        }

        if (config.maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be >= 0");
        }

        if (config.sourceFile == null || config.sourceFile.isBlank()) {
            throw new IllegalArgumentException("sourceFile is required");
        }

        if (config.sourceFormat == null || config.sourceFormat.isBlank()) {
            throw new IllegalArgumentException("sourceFormat is required");
        }

        String fmt = config.sourceFormat.toLowerCase();
        if (!fmt.equals("csv") && !fmt.equals("jsonl")) {
            throw new IllegalArgumentException("Unsupported sourceFormat: " + config.sourceFormat);
        }

        if (config.sinks == null || config.sinks.isEmpty()) {
            throw new IllegalArgumentException("At least one sink must be configured");
        }

        for (SinkConfig s : config.sinks) {
            if (s == null) {
                throw new IllegalArgumentException("sink cannot be null");
            }
            if (s.name == null || s.name.isBlank()) {
                throw new IllegalArgumentException("sink.name is required");
            }
            if (s.type == null || s.type.isBlank()) {
                throw new IllegalArgumentException("sink.type is required");
            }
            if (s.rateLimit <= 0) {
                throw new IllegalArgumentException("sink.rateLimit must be > 0");
            }
            if (s.properties == null) {
                throw new IllegalArgumentException("sink.properties is required");
            }

            SinkType type;
            try {
                type = SinkType.valueOf(s.type.toUpperCase());
            } catch (Exception e) {
                throw new IllegalArgumentException("Unknown sink type: " + s.type);
            }

            switch (type) {
                case REST_API -> {
                    Object endpoint = s.properties.get("endpoint");
                    if (!(endpoint instanceof String) || ((String) endpoint).isBlank()) {
                        throw new IllegalArgumentException("REST_API requires properties.endpoint");
                    }
                }
                case GRPC -> {
                    Object host = s.properties.get("host");
                    Object port = s.properties.get("port");
                    if (!(host instanceof String) || ((String) host).isBlank()) {
                        throw new IllegalArgumentException("GRPC requires properties.host");
                    }
                    if (!(port instanceof Number)) {
                        throw new IllegalArgumentException("GRPC requires properties.port (number)");
                    }
                }
                case MESSAGE_QUEUE -> {
                    Object broker = s.properties.get("broker");
                    Object topic = s.properties.get("topic");
                    if (!(broker instanceof String) || ((String) broker).isBlank()) {
                        throw new IllegalArgumentException("MESSAGE_QUEUE requires properties.broker");
                    }
                    if (!(topic instanceof String) || ((String) topic).isBlank()) {
                        throw new IllegalArgumentException("MESSAGE_QUEUE requires properties.topic");
                    }
                }
                case WIDE_COLUMN_DB -> {
                    Object database = s.properties.get("database");
                    Object table = s.properties.get("table");
                    if (!(database instanceof String) || ((String) database).isBlank()) {
                        throw new IllegalArgumentException("WIDE_COLUMN_DB requires properties.database");
                    }
                    if (!(table instanceof String) || ((String) table).isBlank()) {
                        throw new IllegalArgumentException("WIDE_COLUMN_DB requires properties.table");
                    }
                }
            }
        }
    }

    private void initializeSinks() {
        for (SinkConfig sinkConfig : config.sinks) {
            Sink sink = createSink(sinkConfig);
            sinks.add(sink);
            rateLimiters.put(sink.getName(), new RateLimiter(sink.getRateLimit()));
            sinkStats.put(sink.getName(), new SinkStats());
            logger.info("Initialized sink: {} ({})", sink.getName(), sink.getType().getDisplayName());
        }
    }

    private Sink createSink(SinkConfig config) {
        SinkType type = SinkType.valueOf(config.type.toUpperCase());
        return switch (type) {
            case REST_API -> sinkFactory.createRestApiSink(
                    config.name,
                    (String) config.properties.get("endpoint"),
                    config.rateLimit
            );
            case GRPC -> sinkFactory.createGrpcSink(
                    config.name,
                    (String) config.properties.get("host"),
                    ((Number) config.properties.get("port")).intValue(),
                    config.rateLimit
            );
            case MESSAGE_QUEUE -> sinkFactory.createMessageQueueSink(
                    config.name,
                    (String) config.properties.get("broker"),
                    (String) config.properties.get("topic"),
                    config.rateLimit
            );
            case WIDE_COLUMN_DB -> sinkFactory.createWideColumnDbSink(
                    config.name,
                    (String) config.properties.get("database"),
                    (String) config.properties.get("table"),
                    config.rateLimit
            );
        };
    }

    /**
     * Run the fan-out engine.
     * This method blocks until all records are processed.
     */
    public void run() throws Exception {

        // ✅ Fix 2: disallow running same orchestrator twice
        if (!HAS_RUN_ONCE.compareAndSet(false, true)) {
            throw new IllegalStateException("Orchestrator can only be run once");
        }



        // disallow concurrent run
        if (running.getAndSet(true)) {
            throw new IllegalStateException("Engine is already running");
        }

        startTime = System.currentTimeMillis();
        logger.info("Starting fan-out orchestrator");

        try {
            // Start ingestion in a separate thread
            threadPool.submit(this::performIngestion);

            // Start distribution threads for each sink
            for (Sink sink : sinks) {
                threadPool.submit(() -> performDistribution(sink));
            }

            // Start monitoring thread
            threadPool.submit(this::performMonitoring);

            // Wait for all threads to complete
            threadPool.shutdown();
            boolean completed = threadPool.awaitTermination(Long.MAX_VALUE, TimeUnit.SECONDS);
            if (!completed) {
                logger.warn("Thread pool did not terminate gracefully");
            }

            printFinalStats();
        } finally {
            cleanup();
            running.set(false);
        }
    }

    private void performIngestion() {
        try {
            SourceReader reader = createSourceReader();
            try (reader) {
                while (reader.hasNext() && running.get()) {
                    Record record = reader.next();
                    // Use blocking put to implement backpressure
                    recordQueue.put(record);
                }
                logger.info("Ingestion complete. Total records: {}", reader.getRecordsRead());
            }
        } catch (Exception e) {
            logger.error("Ingestion failed", e);
        }
    }

    private SourceReader createSourceReader() throws Exception {
        Path sourcePath = Paths.get(config.sourceFile);
        return switch (config.sourceFormat.toLowerCase()) {
            case "csv" -> new CsvSourceReader(sourcePath);
            case "jsonl" -> new JsonlSourceReader(sourcePath);
            default -> throw new IllegalArgumentException("Unknown source format: " + config.sourceFormat);
        };
    }

    private void performDistribution(Sink sink) {
        RateLimiter rateLimiter = rateLimiters.get(sink.getName());
        SinkStats stats = sinkStats.get(sink.getName());
        Transformer transformer = TransformerFactory.getTransformer(
                config.sinks.stream()
                        .filter(s -> s.name.equals(sink.getName()))
                        .findFirst()
                        .map(s -> s.format)
                        .orElse("json")
        );

        logger.info("Starting distribution thread for sink: {}", sink.getName());

        try {
            while (running.get() || !recordQueue.isEmpty()) {
                Record record = recordQueue.poll(500, TimeUnit.MILLISECONDS);
                if (record == null) {
                    if (recordQueue.isEmpty() && running.get()) {
                        Thread.sleep(100);
                    }
                    continue;
                }

                rateLimiter.acquire();

                byte[] transformedData;
                try {
                    transformedData = transformer.transform(record);
                } catch (Exception e) {
                    logger.error("Transformation failed for record {} on sink {}", record.getId(), sink.getName(), e);
                    stats.incrementFailed();
                    totalRecordsFailed.incrementAndGet();
                    continue;
                }

                boolean success = sendWithRetries(sink, record, transformedData, stats, 0);
                if (success) {
                    stats.incrementSuccess();
                    totalRecordsProcessed.incrementAndGet();
                } else {
                    stats.incrementFailed();
                    totalRecordsFailed.incrementAndGet();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.warn("Distribution thread interrupted for sink: {}", sink.getName());
        } finally {
            logger.info("Distribution thread completed for sink: {}", sink.getName());
        }
    }

    private boolean sendWithRetries(Sink sink, Record record, byte[] data, SinkStats stats, int attempt) {
        try {
            sink.send(record, data);
            return true;
        } catch (SinkException e) {
            if (e.isRetryable() && attempt < maxRetries) {
                logger.debug("Retrying record {} on sink {} (attempt {})",
                        record.getId(), sink.getName(), attempt + 1);
                try {
                    Thread.sleep(Math.min(1000L * (attempt + 1), 10000));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return false;
                }
                record = record.withIncrementedRetry();
                stats.incrementRetry();
                return sendWithRetries(sink, record, data, stats, attempt + 1);
            } else {
                logger.error("Failed to send record {} to sink {} after {} attempts",
                        record.getId(), sink.getName(), attempt);
                return false;
            }
        }
    }

    private void performMonitoring() {
        try {
            while (running.get()) {
                Thread.sleep(config.statusUpdateIntervalSeconds * 1000L);
                printStatus();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void printStatus() {
        long elapsed = (System.currentTimeMillis() - startTime) / 1000;
        double throughput = elapsed > 0 ? (double) totalRecordsProcessed.get() / elapsed : 0;

        StringBuilder sb = new StringBuilder();
        sb.append("\n=== Status Update ===\n");
        sb.append("Elapsed Time: ").append(elapsed).append("s\n");
        sb.append("Total Processed: ").append(totalRecordsProcessed.get()).append("\n");
        sb.append("Total Failed: ").append(totalRecordsFailed.get()).append("\n");
        sb.append("Throughput: ").append(String.format("%.2f", throughput)).append(" records/sec\n");
        sb.append("Queue Size: ").append(recordQueue.size()).append("\n");

        for (Sink sink : sinks) {
            SinkStats stats = sinkStats.get(sink.getName());
            sb.append("  [").append(sink.getName()).append("] ");
            sb.append("Success: ").append(stats.getSuccess());
            sb.append(", Failed: ").append(stats.getFailed());
            sb.append(", Retries: ").append(stats.getRetries()).append("\n");
        }
        sb.append("===================\n");

        logger.info(sb.toString());
    }

    private void printFinalStats() {
        long elapsed = (System.currentTimeMillis() - startTime) / 1000;
        double throughput = elapsed > 0 ? (double) totalRecordsProcessed.get() / elapsed : 0;

        StringBuilder sb = new StringBuilder();
        sb.append("\n\n");
        sb.append("╔════════════════════════════════════════╗\n");
        sb.append("║        Fan-Out Engine Final Stats      ║\n");
        sb.append("╚════════════════════════════════════════╝\n");
        sb.append("Total Execution Time: ").append(elapsed).append("s\n");
        sb.append("Total Records Processed: ").append(totalRecordsProcessed.get()).append("\n");
        sb.append("Total Records Failed: ").append(totalRecordsFailed.get()).append("\n");
        sb.append("Overall Throughput: ").append(String.format("%.2f", throughput)).append(" records/sec\n\n");

        for (Sink sink : sinks) {
            SinkStats stats = sinkStats.get(sink.getName());
            sb.append("Sink: ").append(sink.getName())
                    .append(" (").append(sink.getType().getDisplayName()).append(")\n");
            sb.append("  ├─ Success: ").append(stats.getSuccess()).append("\n");
            sb.append("  ├─ Failed: ").append(stats.getFailed()).append("\n");
            sb.append("  └─ Retries: ").append(stats.getRetries()).append("\n");
        }

        sb.append("\n");
        logger.info(sb.toString());
    }

    private void cleanup() {
        logger.info("Cleaning up resources");
        for (Sink sink : sinks) {
            try {
                sink.close();
            } catch (Exception e) {
                logger.error("Error closing sink: {}", sink.getName(), e);
            }
        }
        if (!threadPool.isShutdown()) {
            threadPool.shutdownNow();
        }
    }

    /**
     * Statistics for a single sink.
     */
    private static class SinkStats {
        private final AtomicLong success = new AtomicLong(0);
        private final AtomicLong failed = new AtomicLong(0);
        private final AtomicLong retries = new AtomicLong(0);

        void incrementSuccess() { success.incrementAndGet(); }
        void incrementFailed() { failed.incrementAndGet(); }
        void incrementRetry() { retries.incrementAndGet(); }

        long getSuccess() { return success.get(); }
        long getFailed() { return failed.get(); }
        long getRetries() { return retries.get(); }
    }
}












































// package com.fanout.engine.orchestrator;

// import com.fanout.engine.config.ApplicationConfig;
// import com.fanout.engine.config.SinkConfig;
// import com.fanout.engine.ingest.SourceReader;
// import com.fanout.engine.ingest.impl.CsvSourceReader;
// import com.fanout.engine.ingest.impl.JsonlSourceReader;
// import com.fanout.engine.model.Record;
// import com.fanout.engine.sink.Sink;
// import com.fanout.engine.sink.SinkException;
// import com.fanout.engine.sink.SinkFactory;
// import com.fanout.engine.sink.SinkType;
// import com.fanout.engine.throttle.RateLimiter;
// import com.fanout.engine.transform.Transformer;
// import com.fanout.engine.transform.TransformerFactory;
// import org.slf4j.Logger;
// import org.slf4j.LoggerFactory;

// import java.nio.file.Path;
// import java.nio.file.Paths;
// import java.util.ArrayList;
// import java.util.List;
// import java.util.Map;
// import java.util.concurrent.BlockingQueue;
// import java.util.concurrent.ConcurrentHashMap;
// import java.util.concurrent.ExecutorService;
// import java.util.concurrent.Executors;
// import java.util.concurrent.LinkedBlockingQueue;
// import java.util.concurrent.TimeUnit;
// import java.util.concurrent.atomic.AtomicBoolean;
// import java.util.concurrent.atomic.AtomicLong;

// /**
//  * Main orchestrator for the fan-out engine.
//  * Coordinates ingestion, transformation, and distribution to multiple sinks.
//  * Implements backpressure using BlockingQueues and rate limiting per sink.
//  */
// public class FanOutOrchestrator {
//     private static final Logger logger = LoggerFactory.getLogger(FanOutOrchestrator.class);

//     private final ApplicationConfig config;
//     private final SinkFactory sinkFactory;
//     private final List<Sink> sinks;
//     private final Map<String, RateLimiter> rateLimiters;
//     private final Map<String, SinkStats> sinkStats;
//     private final BlockingQueue<Record> recordQueue;
//     private final ExecutorService threadPool;
//     private final int maxRetries;

//     private final AtomicLong totalRecordsProcessed = new AtomicLong(0);
//     private final AtomicLong totalRecordsFailed = new AtomicLong(0);

//     // running = current execution
//     private final AtomicBoolean running = new AtomicBoolean(false);

//     // ✅ ingestionDone = tells workers/monitor when file reading is finished
//     private final AtomicBoolean ingestionDone = new AtomicBoolean(false);

//     // hasRunOnce = orchestrator can be executed only once (required by unit test)
//     private static final AtomicBoolean HAS_RUN_ONCE = new AtomicBoolean(false);

//     private long startTime;

//     public FanOutOrchestrator(ApplicationConfig config) {
//         validateConfig(config);

//         this.config = config;
//         this.sinkFactory = new SinkFactory();
//         this.sinks = new ArrayList<>();
//         this.rateLimiters = new ConcurrentHashMap<>();
//         this.sinkStats = new ConcurrentHashMap<>();
//         this.recordQueue = new LinkedBlockingQueue<>(config.queueCapacity);
//         this.threadPool = Executors.newVirtualThreadPerTaskExecutor(); // Java 21 virtual threads
//         this.maxRetries = config.maxRetries;

//         initializeSinks();
//     }

//     /**
//      * Config validation required for tests.
//      * Throw Exception if config is invalid.
//      */
//     private void validateConfig(ApplicationConfig config) {
//         if (config == null) {
//             throw new IllegalArgumentException("config cannot be null");
//         }

//         if (config.queueCapacity <= 0) {
//             throw new IllegalArgumentException("queueCapacity must be > 0");
//         }

//         if (config.maxRetries < 0) {
//             throw new IllegalArgumentException("maxRetries must be >= 0");
//         }

//         if (config.sourceFile == null || config.sourceFile.isBlank()) {
//             throw new IllegalArgumentException("sourceFile is required");
//         }

//         if (config.sourceFormat == null || config.sourceFormat.isBlank()) {
//             throw new IllegalArgumentException("sourceFormat is required");
//         }

//         String fmt = config.sourceFormat.toLowerCase();
//         if (!fmt.equals("csv") && !fmt.equals("jsonl")) {
//             throw new IllegalArgumentException("Unsupported sourceFormat: " + config.sourceFormat);
//         }

//         if (config.sinks == null || config.sinks.isEmpty()) {
//             throw new IllegalArgumentException("At least one sink must be configured");
//         }

//         for (SinkConfig s : config.sinks) {
//             if (s == null) {
//                 throw new IllegalArgumentException("sink cannot be null");
//             }
//             if (s.name == null || s.name.isBlank()) {
//                 throw new IllegalArgumentException("sink.name is required");
//             }
//             if (s.type == null || s.type.isBlank()) {
//                 throw new IllegalArgumentException("sink.type is required");
//             }
//             if (s.rateLimit <= 0) {
//                 throw new IllegalArgumentException("sink.rateLimit must be > 0");
//             }
//             if (s.properties == null) {
//                 throw new IllegalArgumentException("sink.properties is required");
//             }

//             SinkType type;
//             try {
//                 type = SinkType.valueOf(s.type.toUpperCase());
//             } catch (Exception e) {
//                 throw new IllegalArgumentException("Unknown sink type: " + s.type);
//             }

//             switch (type) {
//                 case REST_API -> {
//                     Object endpoint = s.properties.get("endpoint");
//                     if (!(endpoint instanceof String) || ((String) endpoint).isBlank()) {
//                         throw new IllegalArgumentException("REST_API requires properties.endpoint");
//                     }
//                 }
//                 case GRPC -> {
//                     Object host = s.properties.get("host");
//                     Object port = s.properties.get("port");
//                     if (!(host instanceof String) || ((String) host).isBlank()) {
//                         throw new IllegalArgumentException("GRPC requires properties.host");
//                     }
//                     if (!(port instanceof Number)) {
//                         throw new IllegalArgumentException("GRPC requires properties.port (number)");
//                     }
//                 }
//                 case MESSAGE_QUEUE -> {
//                     Object broker = s.properties.get("broker");
//                     Object topic = s.properties.get("topic");
//                     if (!(broker instanceof String) || ((String) broker).isBlank()) {
//                         throw new IllegalArgumentException("MESSAGE_QUEUE requires properties.broker");
//                     }
//                     if (!(topic instanceof String) || ((String) topic).isBlank()) {
//                         throw new IllegalArgumentException("MESSAGE_QUEUE requires properties.topic");
//                     }
//                 }
//                 case WIDE_COLUMN_DB -> {
//                     Object database = s.properties.get("database");
//                     Object table = s.properties.get("table");
//                     if (!(database instanceof String) || ((String) database).isBlank()) {
//                         throw new IllegalArgumentException("WIDE_COLUMN_DB requires properties.database");
//                     }
//                     if (!(table instanceof String) || ((String) table).isBlank()) {
//                         throw new IllegalArgumentException("WIDE_COLUMN_DB requires properties.table");
//                     }
//                 }
//             }
//         }
//     }

//     private void initializeSinks() {
//         for (SinkConfig sinkConfig : config.sinks) {
//             Sink sink = createSink(sinkConfig);
//             sinks.add(sink);
//             rateLimiters.put(sink.getName(), new RateLimiter(sink.getRateLimit()));
//             sinkStats.put(sink.getName(), new SinkStats());
//             logger.info("Initialized sink: {} ({})", sink.getName(), sink.getType().getDisplayName());
//         }
//     }

//     private Sink createSink(SinkConfig config) {
//         SinkType type = SinkType.valueOf(config.type.toUpperCase());
//         return switch (type) {
//             case REST_API -> sinkFactory.createRestApiSink(
//                     config.name,
//                     (String) config.properties.get("endpoint"),
//                     config.rateLimit
//             );
//             case GRPC -> sinkFactory.createGrpcSink(
//                     config.name,
//                     (String) config.properties.get("host"),
//                     ((Number) config.properties.get("port")).intValue(),
//                     config.rateLimit
//             );
//             case MESSAGE_QUEUE -> sinkFactory.createMessageQueueSink(
//                     config.name,
//                     (String) config.properties.get("broker"),
//                     (String) config.properties.get("topic"),
//                     config.rateLimit
//             );
//             case WIDE_COLUMN_DB -> sinkFactory.createWideColumnDbSink(
//                     config.name,
//                     (String) config.properties.get("database"),
//                     (String) config.properties.get("table"),
//                     config.rateLimit
//             );
//         };
//     }

//     /**
//      * Run the fan-out engine.
//      * This method blocks until all records are processed.
//      */
//     public void run() throws Exception {

//         // disallow running same orchestrator twice (unit test requirement)
//         if (!HAS_RUN_ONCE.compareAndSet(false, true)) {
//             throw new IllegalStateException("Orchestrator can only be run once");
//         }

//         // disallow concurrent run
//         if (running.getAndSet(true)) {
//             throw new IllegalStateException("Engine is already running");
//         }

//         // reset for this run
//         ingestionDone.set(false);

//         startTime = System.currentTimeMillis();
//         logger.info("Starting fan-out orchestrator");

//         try {
//             // Start ingestion
//             threadPool.submit(this::performIngestion);

//             // Start distribution threads for each sink
//             for (Sink sink : sinks) {
//                 threadPool.submit(() -> performDistribution(sink));
//             }

//             // Start monitoring thread
//             threadPool.submit(this::performMonitoring);

//             // Wait for all threads to complete
//             threadPool.shutdown();
//             boolean completed = threadPool.awaitTermination(Long.MAX_VALUE, TimeUnit.SECONDS);
//             if (!completed) {
//                 logger.warn("Thread pool did not terminate gracefully");
//             }

//             printFinalStats();
//         } finally {
//             cleanup();
//             running.set(false);
//         }
//     }

//     private void performIngestion() {
//         try {
//             SourceReader reader = createSourceReader();
//             try (reader) {
//                 while (reader.hasNext() && running.get()) {
//                     Record record = reader.next();
//                     recordQueue.put(record); // backpressure
//                 }
//                 logger.info("Ingestion complete. Total records: {}", reader.getRecordsRead());
//             }
//         } catch (Exception e) {
//             logger.error("Ingestion failed", e);
//         } finally {
//             // ✅ critical: signal other threads to stop once queue drains
//             ingestionDone.set(true);
//         }
//     }

//     private SourceReader createSourceReader() throws Exception {
//         Path sourcePath = Paths.get(config.sourceFile);
//         return switch (config.sourceFormat.toLowerCase()) {
//             case "csv" -> new CsvSourceReader(sourcePath);
//             case "jsonl" -> new JsonlSourceReader(sourcePath);
//             default -> throw new IllegalArgumentException("Unknown source format: " + config.sourceFormat);
//         };
//     }

//     private void performDistribution(Sink sink) {
//         RateLimiter rateLimiter = rateLimiters.get(sink.getName());
//         SinkStats stats = sinkStats.get(sink.getName());
//         Transformer transformer = TransformerFactory.getTransformer(
//                 config.sinks.stream()
//                         .filter(s -> s.name.equals(sink.getName()))
//                         .findFirst()
//                         .map(s -> s.format)
//                         .orElse("json")
//         );

//         logger.info("Starting distribution thread for sink: {}", sink.getName());

//         try {
//             // ✅ stop when ingestion finished AND queue is empty
//             while (!ingestionDone.get() || !recordQueue.isEmpty()) {

//                 Record record = recordQueue.poll(500, TimeUnit.MILLISECONDS);
//                 if (record == null) {
//                     continue;
//                 }

//                 rateLimiter.acquire();

//                 byte[] transformedData;
//                 try {
//                     transformedData = transformer.transform(record);
//                 } catch (Exception e) {
//                     logger.error("Transformation failed for record {} on sink {}", record.getId(), sink.getName(), e);
//                     stats.incrementFailed();
//                     totalRecordsFailed.incrementAndGet();
//                     continue;
//                 }

//                 boolean success = sendWithRetries(sink, record, transformedData, stats, 0);
//                 if (success) {
//                     stats.incrementSuccess();
//                     totalRecordsProcessed.incrementAndGet();
//                 } else {
//                     stats.incrementFailed();
//                     totalRecordsFailed.incrementAndGet();
//                 }
//             }
//         } catch (InterruptedException e) {
//             Thread.currentThread().interrupt();
//             logger.warn("Distribution thread interrupted for sink: {}", sink.getName());
//         } finally {
//             logger.info("Distribution thread completed for sink: {}", sink.getName());
//         }
//     }

//     private boolean sendWithRetries(Sink sink, Record record, byte[] data, SinkStats stats, int attempt) {
//         try {
//             sink.send(record, data);
//             return true;
//         } catch (SinkException e) {
//             if (e.isRetryable() && attempt < maxRetries) {
//                 logger.debug("Retrying record {} on sink {} (attempt {})",
//                         record.getId(), sink.getName(), attempt + 1);
//                 try {
//                     Thread.sleep(Math.min(1000L * (attempt + 1), 10000));
//                 } catch (InterruptedException ie) {
//                     Thread.currentThread().interrupt();
//                     return false;
//                 }
//                 record = record.withIncrementedRetry();
//                 stats.incrementRetry();
//                 return sendWithRetries(sink, record, data, stats, attempt + 1);
//             } else {
//                 logger.error("Failed to send record {} to sink {} after {} attempts",
//                         record.getId(), sink.getName(), attempt);
//                 return false;
//             }
//         }
//     }

//     private void performMonitoring() {
//         try {
//             // ✅ stop when ingestion finished AND queue is empty
//             while (!ingestionDone.get() || !recordQueue.isEmpty()) {
//                 long interval = Math.max(1, config.statusUpdateIntervalSeconds);
//                 Thread.sleep(interval * 1000L);
//                 printStatus();
//             }
//         } catch (InterruptedException e) {
//             Thread.currentThread().interrupt();
//         }
//     }

//     private void printStatus() {
//         long elapsed = (System.currentTimeMillis() - startTime) / 1000;
//         double throughput = elapsed > 0 ? (double) totalRecordsProcessed.get() / elapsed : 0;

//         StringBuilder sb = new StringBuilder();
//         sb.append("\n=== Status Update ===\n");
//         sb.append("Elapsed Time: ").append(elapsed).append("s\n");
//         sb.append("Total Processed: ").append(totalRecordsProcessed.get()).append("\n");
//         sb.append("Total Failed: ").append(totalRecordsFailed.get()).append("\n");
//         sb.append("Throughput: ").append(String.format("%.2f", throughput)).append(" records/sec\n");
//         sb.append("Queue Size: ").append(recordQueue.size()).append("\n");

//         for (Sink sink : sinks) {
//             SinkStats stats = sinkStats.get(sink.getName());
//             sb.append("  [").append(sink.getName()).append("] ");
//             sb.append("Success: ").append(stats.getSuccess());
//             sb.append(", Failed: ").append(stats.getFailed());
//             sb.append(", Retries: ").append(stats.getRetries()).append("\n");
//         }
//         sb.append("===================\n");

//         logger.info(sb.toString());
//     }

//     private void printFinalStats() {
//         long elapsed = (System.currentTimeMillis() - startTime) / 1000;
//         double throughput = elapsed > 0 ? (double) totalRecordsProcessed.get() / elapsed : 0;

//         StringBuilder sb = new StringBuilder();
//         sb.append("\n\n");
//         sb.append("╔════════════════════════════════════════╗\n");
//         sb.append("║        Fan-Out Engine Final Stats      ║\n");
//         sb.append("╚════════════════════════════════════════╝\n");
//         sb.append("Total Execution Time: ").append(elapsed).append("s\n");
//         sb.append("Total Records Processed: ").append(totalRecordsProcessed.get()).append("\n");
//         sb.append("Total Records Failed: ").append(totalRecordsFailed.get()).append("\n");
//         sb.append("Overall Throughput: ").append(String.format("%.2f", throughput)).append(" records/sec\n\n");

//         for (Sink sink : sinks) {
//             SinkStats stats = sinkStats.get(sink.getName());
//             sb.append("Sink: ").append(sink.getName())
//                     .append(" (").append(sink.getType().getDisplayName()).append(")\n");
//             sb.append("  ├─ Success: ").append(stats.getSuccess()).append("\n");
//             sb.append("  ├─ Failed: ").append(stats.getFailed()).append("\n");
//             sb.append("  └─ Retries: ").append(stats.getRetries()).append("\n");
//         }

//         sb.append("\n");
//         logger.info(sb.toString());
//     }

//     private void cleanup() {
//         logger.info("Cleaning up resources");
//         for (Sink sink : sinks) {
//             try {
//                 sink.close();
//             } catch (Exception e) {
//                 logger.error("Error closing sink: {}", sink.getName(), e);
//             }
//         }
//         if (!threadPool.isShutdown()) {
//             threadPool.shutdownNow();
//         }
//     }

//     /**
//      * Statistics for a single sink.
//      */
//     private static class SinkStats {
//         private final AtomicLong success = new AtomicLong(0);
//         private final AtomicLong failed = new AtomicLong(0);
//         private final AtomicLong retries = new AtomicLong(0);

//         void incrementSuccess() { success.incrementAndGet(); }
//         void incrementFailed() { failed.incrementAndGet(); }
//         void incrementRetry() { retries.incrementAndGet(); }

//         long getSuccess() { return success.get(); }
//         long getFailed() { return failed.get(); }
//         long getRetries() { return retries.get(); }
//     }
// }
