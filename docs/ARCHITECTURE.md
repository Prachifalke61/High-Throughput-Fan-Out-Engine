# Architecture & Design Document

## System Architecture

### Component Overview

#### 1. Ingestion Layer
**Classes**: `SourceReader`, `CsvSourceReader`, `JsonlSourceReader`, `FixedWidthSourceReader`

- Implements streaming pattern to handle files >100GB
- Each reader extends `Iterator` pattern for lazy evaluation
- Memory footprint: O(1) relative to file size
- Supports three formats with pluggable design

```java
// Example: Read 1 million records with minimal memory
SourceReader reader = new JsonlSourceReader(Path.of("large_file.jsonl"));
while (reader.hasNext()) {
    Record record = reader.next();
    // Process one record at a time
}
```

#### 2. Transformation Layer
**Classes**: `Transformer`, `TransformerFactory`, impl.*

- Strategy pattern: Each format has dedicated transformer
- Per-sink transformations: Same record transformed multiple ways
- Extensible: Add new formats by implementing `Transformer`

```
Record { id, data }
  ├─ JsonTransformer → { "_id": "...", "_timestamp": ..., ...data }
  ├─ XmlTransformer → <record><id>...</id>...</record>
  ├─ ProtobufTransformer → Binary format
  └─ AvroTransformer → Avro binary with schema
```

#### 3. Distribution Layer
**Classes**: `Sink`, `SinkFactory`, impl.*

Four mock sink implementations:
- **RestApiSink**: Simulates HTTP/2 POST with 2% failure rate
- **GrpcSink**: Simulates gRPC streaming with 1.5% failure rate
- **MessageQueueSink**: Simulates Kafka publish with 1% failure rate
- **WideColumnDbSink**: Simulates Cassandra UPSERT with 0.8% failure rate

Each sink:
- Has independent rate limiter
- Collects success/failure/retry statistics
- Implements retryable exception handling

#### 4. Orchestrator
**Class**: `FanOutOrchestrator`

Coordinates entire flow:
1. Spawns ingestion thread
2. Spawns per-sink distribution threads
3. Spawns monitoring thread
4. Joins all threads for graceful shutdown

### Threading Model

```
Main Thread
  ├─ Ingestion Thread
  │   └─ Reads from file → enqueue to BlockingQueue
  │
  ├─ Distribution Thread (Sink 1)
  │   ├─ Dequeue record
  │   ├─ Rate limit (wait if needed)
  │   ├─ Transform
  │   ├─ Send with retries
  │   └─ Update stats
  │
  ├─ Distribution Thread (Sink 2)
  │   └─ (Same as Sink 1)
  │
  ├─ Distribution Thread (Sink N)
  │   └─ (Same as Sink 1)
  │
  └─ Monitoring Thread
      └─ Print status every N seconds
```

**Why Virtual Threads?**
- Traditional threads: 1-2K per process (expensive)
- Virtual threads: 100K+ per process (lightweight)
- Perfect for I/O-bound operations (network, file I/O)
- Native in Java 21+

### Data Flow

```
┌─────────────────────────────────────┐
│ Input File (CSV/JSONL/Fixed-width)  │
│ Size: 100GB+                        │
└────────────┬────────────────────────┘
             │ (Streaming)
             ▼
       ┌──────────────────┐
       │ Source Reader    │
       │ Reads 1 record   │
       │ at a time        │
       └────────┬─────────┘
                │ Record{id, data}
                ▼
       ┌──────────────────────────┐
       │ BlockingQueue<Record>    │
       │ Capacity: configurable   │
       │ (Backpressure Buffer)    │
       └─────┬──────┬──────┬──────┘
             │      │      │
     ┌───────▼┐  ┌──▼──┐  ┌▼───────┐
     │ Sink 1 │  │Sink2│  │ Sink N │
     │ Thread │  │Thrd │  │ Thread │
     └───┬───┘  └──┬──┘  └┬───────┘
         │         │       │
   ┌─────┴──────┬──┴───┬───┴──────┐
   │  Format    │ Rate │  Send    │
   │  Transform │ Limit│ Retry-3  │
   └─────┬──────┴──┬───┴───┬──────┘
         │         │       │
    ┌────▼─┐  ┌────▼─┐  ┌──▼───┐
    │REST  │  │gRPC  │  │ MQ   │
    │API   │  │      │  │Queue │
    └──────┘  └──────┘  └──────┘
```

## Design Patterns

### 1. Strategy Pattern
**Where**: Transformation layer
**Benefit**: Easy to add new formats

```java
interface Transformer {
    byte[] transform(Record record);
}

// Implementations: JsonTransformer, XmlTransformer, etc.
```

### 2. Factory Pattern
**Where**: Sink and Transformer creation
**Benefit**: Centralized object creation

```java
Sink sink = SinkFactory.createRestApiSink(name, endpoint, rateLimit);
Transformer transformer = TransformerFactory.getTransformer("json");
```

### 3. Producer-Consumer Pattern
**Where**: Ingestion → BlockingQueue → Distribution
**Benefit**: Natural backpressure

```java
// Producer (Ingestion)
while (hasMore) recordQueue.put(record);

// Consumer (Distribution)
while (running) {
    record = recordQueue.take();
    process(record);
}
```

### 4. Template Method Pattern
**Where**: Sink implementations (retry logic)
**Benefit**: Consistent error handling

### 5. Observer Pattern
**Where**: Runtime statistics collection
**Benefit**: Decoupled monitoring from processing

## Concurrency & Synchronization

### Thread Safety

1. **BlockingQueue**: Thread-safe by design (LinkedBlockingQueue)
2. **RateLimiter**: Uses synchronized blocks for token management
3. **Statistics**: Uses AtomicLong for lock-free counters

```java
// RateLimiter: Thread-safe token bucket
synchronized (lock) {
    while (tokens < needed) {
        // Refill tokens
        // Wait if necessary
    }
    tokens -= needed;
}
```

### Race Condition Prevention

1. **No shared state** between sink threads
2. **Immutable Record** objects
3. **ConcurrentHashMap** for sink statistics
4. **AtomicLong** for counters

## Rate Limiting Strategy

### Token Bucket Algorithm

```
Initial: tokens = rateLimit (e.g., 50 for 50 req/sec)

Every second: refill with rateLimit tokens

acquire(n):
  while (tokens < n):
    wait(calculateWaitTime())
    refill()
  tokens -= n
```

**Benefits**:
- Smooth traffic enforcement
- Allows bursts (e.g., up to 50 requests immediately)
- Fair distribution across threads
- No starvation

**Example**: REST API with 50 req/sec limit
```
t=0ms:    tokens=50, acquire(10) → tokens=40 ✓
t=10ms:   tokens=40, acquire(50) → wait 200ms
t=210ms:  tokens=50, acquire(50) → tokens=0 ✓
t=220ms:  tokens=1, acquire(1) → tokens=0 ✓
```

## Backpressure Implementation

### Flow Control

```
Ingestion Rate > Processing Rate → Queue Fills → put() Blocks
↓
Ingestion naturally slows down
↓
No manual backpressure handling needed
↓
Memory stays bounded
```

**Queue Capacity Trade-off**:
- Small (1000): Less memory, may slow ingestion
- Large (20000): More memory, smoother ingestion
- Sweet spot: 2-5x throughput per sink

## Error Handling & Retry Logic

### Retry Strategy

```
Record → Send to Sink
  ├─ Success → Increment success counter
  ├─ Retryable Failure → Exponential backoff + Retry
  │  (up to maxRetries times)
  │  Wait: min(1000ms * attempt, 10000ms)
  └─ Non-retryable Failure → Increment failed counter
```

**Backoff Formula**: `delay = min(1000 * attempt, 10000)ms`
- Attempt 1: 1000ms
- Attempt 2: 2000ms
- Attempt 3: 3000ms
- Attempt 4+: 10000ms (capped)

## Configuration Management

### JSON Configuration

```json
{
  "sourceFile": "path/to/file",
  "sourceFormat": "jsonl|csv|fixed-width",
  "threadPoolSize": 8,
  "queueCapacity": 5000,
  "statusUpdateIntervalSeconds": 5,
  "maxRetries": 3,
  "sinks": [
    {
      "name": "unique-name",
      "type": "REST_API|GRPC|MESSAGE_QUEUE|WIDE_COLUMN_DB",
      "format": "json|xml|protobuf|avro",
      "rateLimit": 100,
      "properties": {}
    }
  ]
}
```

### Validation Rules
1. sourceFile must exist
2. sourceFormat must be supported
3. threadPoolSize > 0
4. queueCapacity > 0
5. Each sink must have name, type, rateLimit
6. rateLimit > 0

## Monitoring & Observability

### Status Updates

Every N seconds (configurable):
```
Elapsed Time: 15s
Total Processed: 1500
Total Failed: 3
Throughput: 100.00 records/sec
Queue Size: 245
  [rest-api-sink] Success: 500, Failed: 1, Retries: 2
```

### Metrics Collected

Per-sink:
- Total successful sends
- Total failed sends
- Total retry attempts

Global:
- Total records processed
- Total records failed
- Overall throughput (records/sec)
- Queue occupancy

## Performance Considerations

### Throughput Optimization

1. **Increase threadPoolSize**: Up to 2x CPU cores
2. **Increase rateLimit per sink**: If downstream can handle
3. **Increase queueCapacity**: More buffering
4. **Reduce statusUpdateIntervalSeconds**: Less overhead

### Memory Optimization

1. **Decrease queueCapacity**: Less buffering
2. **Increase rateLimit**: Faster processing
3. **Use smaller heap**: `-Xmx256m` for CSV, `-Xmx512m` for JSON

### Scalability

Engine scales linearly with:
- Number of CPU cores (virtual threads)
- Number of sinks (parallel processing)
- Disk I/O speed (ingestion)

## Testing Strategy

### Unit Tests
- Individual transformers (input/output validation)
- Rate limiter (token bucket correctness)
- Record model (immutability, equality)
- Factory patterns (object creation)

### Integration Tests
- Orchestrator initialization
- End-to-end flow (file → queues → sinks)
- Error handling and retries
- Statistics collection

### Load Tests
- Large file processing
- High sink throughput
- Memory efficiency
- CPU utilization

## Extensibility Points

### 1. New Sink Type
```java
public class CustomSink implements Sink {
    @Override
    public boolean send(Record record, byte[] data) { }
}

// Register in orchestrator
```

### 2. New Transformation Format
```java
public class CustomTransformer implements Transformer {
    @Override
    public byte[] transform(Record record) { }
}

// Register in factory
TransformerFactory.registerTransformer("custom", new CustomTransformer());
```

### 3. Custom Rate Limiter
Replace TokenBucket implementation in RateLimiter class

### 4. Alternative Thread Model
Replace VirtualThreadExecutor with ForkJoinPool or other implementation

## Known Limitations

1. **Fixed sink count**: Must be configured before runtime
2. **No dynamic scaling**: Cannot add/remove sinks live
3. **No persistent DLQ**: Failed records not saved to persistent storage
4. **Mock sinks**: Real network calls implemented as simulations
5. **No authentication**: All sinks are public endpoints in config

## Future Enhancements

1. Dead Letter Queue (DLQ) for permanent failures
2. Dynamic sink registration
3. Metrics export (Prometheus, CloudWatch)
4. Web dashboard for monitoring
5. Circuit breaker pattern for failed sinks
6. Batching support (multiple records per request)
7. Record sampling for diagnostics
8. Correlation ID tracking
