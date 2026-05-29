# Project Structure & Files

## Overview

This document provides a comprehensive guide to all files in the Distributed Data Fan-Out & Transformation Engine project.

## Directory Structure

```
Assignment\ 2/
├── pom.xml                           # Maven build configuration
├── config.json                       # Main configuration (JSON input)
├── config-csv.json                   # Configuration for CSV input
├── config-simple.json                # Minimal configuration for testing
├── docker-compose.yml                # Docker infrastructure
├── .gitignore                        # Git ignore patterns
├── README.md                         # Main documentation
│
├── docs/
│   ├── ARCHITECTURE.md               # Detailed architecture & design
│   └── SETUP_GUIDE.md                # Quick start guide
│
├── data/
│   ├── sample_input.jsonl            # Sample JSONL data (10 records)
│   ├── sample_input.csv              # Sample CSV data
│   └── sample_products.jsonl         # Extended sample data
│
├── src/main/java/com/fanout/
│   ├── Application.java              # Entry point
│   │
│   ├── engine/
│   │   ├── Engine.java               # (if stub exists)
│   │
│   ├── model/
│   │   └── Record.java               # Data model for records
│   │
│   ├── config/
│   │   ├── ApplicationConfig.java     # Main config object
│   │   ├── SinkConfig.java            # Sink config object
│   │   └── ConfigLoader.java          # JSON config loader
│   │
│   ├── ingest/
│   │   ├── SourceReader.java          # Interface for file readers
│   │   └── impl/
│   │       ├── CsvSourceReader.java   # CSV file reader
│   │       ├── JsonlSourceReader.java # JSONL file reader
│   │       └── FixedWidthSourceReader.java  # Fixed-width reader
│   │
│   ├── transform/
│   │   ├── Transformer.java           # Transformation interface
│   │   ├── TransformationException.java # Custom exception
│   │   ├── TransformerFactory.java     # Factory for transformers
│   │   └── impl/
│   │       ├── JsonTransformer.java    # JSON format
│   │       ├── XmlTransformer.java     # XML format
│   │       ├── ProtobufTransformer.java # Protobuf format
│   │       └── AvroTransformer.java    # Avro format
│   │
│   ├── sink/
│   │   ├── Sink.java                  # Sink interface
│   │   ├── SinkType.java              # Sink type enum
│   │   ├── SinkException.java          # Sink exception
│   │   ├── SinkFactory.java            # Factory for sinks
│   │   └── impl/
│   │       ├── RestApiSink.java        # REST API sink
│   │       ├── GrpcSink.java           # gRPC sink
│   │       ├── MessageQueueSink.java   # Message Queue sink
│   │       └── WideColumnDbSink.java   # Wide-column DB sink
│   │
│   ├── throttle/
│   │   └── RateLimiter.java            # Token bucket rate limiter
│   │
│   └── orchestrator/
│       └── FanOutOrchestrator.java     # Main orchestrator
│
├── src/main/resources/
│   └── logback.xml                   # Logging configuration
│
└── src/test/java/com/fanout/
    ├── engine/
    │   └── orchestrator/
    │       └── FanOutOrchestratorTest.java  # Integration tests
    │
    ├── model/
    │   └── RecordTest.java            # Record model tests
    │
    ├── transform/
    │   ├── TransformerFactoryTest.java # Factory tests
    │   └── impl/
    │       ├── JsonTransformerTest.java # JSON transformer tests
    │       └── XmlTransformerTest.java  # XML transformer tests
    │
    └── throttle/
        └── RateLimiterTest.java       # Rate limiter tests
```

## Key Files Explained

### Core Configuration
- **pom.xml**: Maven build descriptor
  - Java 21 target
  - Dependencies: Gson, Apache Commons CSV, Avro, Protobuf, gRPC, Logback
  - Build plugins: Compiler, JAR, Assembly

- **config.json**: Main application configuration
  - Source file path and format
  - Thread pool and queue settings
  - Sink definitions with rate limits

### Entry Point
- **Application.java**: Main class
  - Loads configuration from file
  - Creates FanOutOrchestrator
  - Runs the engine

### Data Model
- **Record.java**: Immutable record representation
  - Stores ID, data map, timestamp, retry count
  - Methods for retry tracking

### Configuration System
- **ApplicationConfig.java**: Main configuration object
- **SinkConfig.java**: Individual sink configuration
- **ConfigLoader.java**: Loads and validates JSON config

### Ingestion Layer
- **SourceReader.java**: Abstract interface
- **CsvSourceReader.java**: Streams CSV files
- **JsonlSourceReader.java**: Streams JSONL files
- **FixedWidthSourceReader.java**: Streams fixed-width files

### Transformation Layer
- **Transformer.java**: Strategy interface
- **TransformerFactory.java**: Factory for creating transformers
- **JsonTransformer.java**: Transforms to JSON
- **XmlTransformer.java**: Transforms to XML
- **ProtobufTransformer.java**: Transforms to Protobuf
- **AvroTransformer.java**: Transforms to Avro

### Distribution Layer
- **Sink.java**: Sink interface
- **SinkType.java**: Enum of sink types
- **SinkFactory.java**: Factory for creating sinks
- **RestApiSink.java**: REST API mock sink
- **GrpcSink.java**: gRPC mock sink
- **MessageQueueSink.java**: Message queue mock sink
- **WideColumnDbSink.java**: Wide-column DB mock sink

### Throttling
- **RateLimiter.java**: Token bucket algorithm implementation

### Orchestration
- **FanOutOrchestrator.java**: Main orchestrator
  - Manages ingestion, distribution, monitoring threads
  - Handles backpressure via BlockingQueue
  - Collects statistics and prints reports

### Testing
- **FanOutOrchestratorTest.java**: Integration tests
- **RecordTest.java**: Model tests
- **TransformerFactoryTest.java**: Factory tests
- **JsonTransformerTest.java**: JSON transformer tests
- **XmlTransformerTest.java**: XML transformer tests
- **RateLimiterTest.java**: Rate limiter tests

### Documentation
- **README.md**: Main project documentation
  - Overview, features, setup, configuration
  - Performance tuning, monitoring
  - Design decisions, assumptions

- **ARCHITECTURE.md**: Detailed architecture
  - System components breakdown
  - Threading model
  - Design patterns used
  - Rate limiting strategy
  - Error handling approach

- **SETUP_GUIDE.md**: Quick start guide
  - Build and run instructions
  - Configuration examples
  - Sample data creation
  - Troubleshooting tips

### Infrastructure
- **docker-compose.yml**: Optional Docker setup
  - Kafka, Zookeeper, Cassandra, Nginx services

## File Dependencies

### Critical Path
```
Application.java
  ↓
ConfigLoader.java → ApplicationConfig.java
  ↓
FanOutOrchestrator.java
  ├→ SourceReader (CsvSourceReader, JsonlSourceReader)
  ├→ Transformer (transformers via factory)
  ├→ Sink (sinks via factory)
  ├→ RateLimiter
  └→ MonitoringThread
```

### Build Path
```
pom.xml
  ├→ Compile all .java files
  ├→ Copy resources (logback.xml)
  └→ Create fat JAR with dependencies
```

## Configuration Files

### config.json
Default configuration with all 4 sink types

### config-csv.json
CSV input variant

### config-simple.json
Minimal configuration for quick testing

## Data Files

### sample_input.jsonl (10 records)
Customer transaction data in JSONL format

### sample_input.csv (10 records)
Same data in CSV format

### sample_products.jsonl (20 records)
Extended product data for testing

## Test Files

### Unit Tests
- 11 test cases across 5 test classes
- Coverage: transformers, rate limiter, model, factory

### Integration Tests
- Orchestrator initialization and error handling
- Mock data processing

## Logging

### logback.xml
- Log level: INFO (can change to DEBUG)
- Output: Console + File (logs/fanout-engine.log)
- Rolling: Daily, max 100MB per file

## Build Artifacts

### target/
Generated during `mvn clean package`:
- **classes/**: Compiled .class files
- **dist-fanout-engine-1.0.0.jar**: Regular JAR
- **dist-fanout-engine-1.0.0-jar-with-dependencies.jar**: Fat JAR (runnable)
- **surefire-reports/**: Test reports

## Code Statistics

- **Total Java Files**: 42
  - Main classes: 26
  - Test classes: 6
  - Support classes: 10

- **Total Lines of Code**: ~3500
  - Implementation: ~2700
  - Tests: ~800

- **Key Classes by Purpose**:
  - Orchestration: 1 (FanOutOrchestrator)
  - Ingestion: 4 (reader interface + 3 implementations)
  - Transformation: 5 (interface + factory + 4 implementations)
  - Distribution: 6 (interface + factory + 4 implementations + type enum)
  - Configuration: 3 (config objects + loader)
  - Throttling: 1 (RateLimiter)
  - Model: 1 (Record)

## Version Control

Recommended git commits:
1. Initial project structure
2. Add domain models (Record, transformers, sinks)
3. Implement ingestion layer
4. Implement transformation strategies
5. Implement distribution sinks
6. Add orchestrator & concurrency
7. Add configuration system
8. Add unit tests
9. Add integration tests
10. Add documentation
11. Add sample data
12. Final polish & optimization

## Deployment

### Development
```bash
java -Xmx512m -jar target/dist-fanout-engine-1.0.0-jar-with-dependencies.jar
```

### Production
```bash
java -Xmx2048m -Dprop=value -jar dist-fanout-engine-1.0.0-jar-with-dependencies.jar
```

### Docker (Optional)
```bash
docker build -t fanout-engine .
docker run -Xmx1024m fanout-engine
```

## Customization Points

1. Add new Sink: Implement Sink interface + register in SinkFactory
2. Add new Transformer: Implement Transformer interface + register in TransformerFactory
3. Add new source format: Implement SourceReader + add to createSourceReader()
4. Modify rate limiting: Replace RateLimiter algorithm
5. Custom retry policy: Modify sendWithRetries() method
6. Different thread model: Replace VirtualThreadExecutor

## Future Enhancements

- Persistent Dead Letter Queue
- Metrics export (Prometheus)
- Web-based monitoring dashboard
- Circuit breaker pattern
- Batch operation support
- Correlation ID tracking
- Record sampling for diagnostics
