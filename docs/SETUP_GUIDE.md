# Quick Start Guide

## 5-Minute Setup

### Step 1: Clone and Build
```bash
# Navigate to project directory
cd Assignment\ 2

# Build the project
mvn clean package -DskipTests
```

Expected output: `BUILD SUCCESS`

### Step 2: Run with Sample Data
```bash
# Run with default config (uses sample JSONL file)
java -Xmx512m -jar target/distributed-fanout-engine-1.0.0-jar-with-dependencies.jar
```

You should see:
```
[INFO] Starting Distributed Data Fan-Out & Transformation Engine
[INFO] Configuration loaded: ApplicationConfig{...}
[INFO] Starting fan-out orchestrator
[INFO] Status Update (every 5 seconds)
...
[INFO] Engine completed successfully
```

## Configuration Examples

### Example 1: CSV Input with Multiple Sinks

Create `config.json`:
```json
{
  "sourceFile": "data/customers.csv",
  "sourceFormat": "csv",
  "threadPoolSize": 4,
  "queueCapacity": 1000,
  "statusUpdateIntervalSeconds": 5,
  "maxRetries": 3,
  "sinks": [
    {
      "name": "json-api",
      "type": "REST_API",
      "format": "json",
      "rateLimit": 100,
      "properties": {
        "endpoint": "http://localhost:8080/api/records"
      }
    },
    {
      "name": "async-db",
      "type": "WIDE_COLUMN_DB",
      "format": "avro",
      "rateLimit": 500,
      "properties": {
        "database": "events",
        "table": "customer_updates"
      }
    }
  ]
}
```

### Example 2: High-Throughput Setup

```json
{
  "sourceFile": "data/large_file.jsonl",
  "sourceFormat": "jsonl",
  "threadPoolSize": 16,
  "queueCapacity": 10000,
  "statusUpdateIntervalSeconds": 2,
  "maxRetries": 5,
  "sinks": [
    {
      "name": "message-queue",
      "type": "MESSAGE_QUEUE",
      "format": "xml",
      "rateLimit": 5000,
      "properties": {
        "broker": "kafka:9092",
        "topic": "events"
      }
    }
  ]
}
```

### Example 3: Reliability-Focused Setup

```json
{
  "sourceFile": "data/critical_data.csv",
  "sourceFormat": "csv",
  "threadPoolSize": 2,
  "queueCapacity": 500,
  "statusUpdateIntervalSeconds": 10,
  "maxRetries": 10,
  "sinks": [
    {
      "name": "primary-sink",
      "type": "WIDE_COLUMN_DB",
      "format": "avro",
      "rateLimit": 50,
      "properties": {
        "database": "critical_db",
        "table": "audit_log"
      }
    },
    {
      "name": "backup-sink",
      "type": "MESSAGE_QUEUE",
      "format": "json",
      "rateLimit": 50,
      "properties": {
        "broker": "kafka-backup:9092",
        "topic": "audit_backup"
      }
    }
  ]
}
```

## Creating Sample Input Files

### JSONL Format
```bash
cat > data/input.jsonl << 'EOF'
{"user_id": "u1", "action": "login", "timestamp": "2024-01-15T10:30:00Z"}
{"user_id": "u2", "action": "purchase", "timestamp": "2024-01-15T10:31:00Z", "amount": 99.99}
{"user_id": "u3", "action": "logout", "timestamp": "2024-01-15T10:32:00Z"}
EOF
```

### CSV Format
```bash
cat > data/input.csv << 'EOF'
user_id,action,timestamp,details
u1,login,2024-01-15T10:30:00Z,device=mobile
u2,purchase,2024-01-15T10:31:00Z,amount=99.99
u3,logout,2024-01-15T10:32:00Z,
EOF
```

### Fixed-Width Format
```bash
cat > data/input.txt << 'EOF'
User    Action   Status  Amount
u001    login    ok      0.00
u002    purchase ok      99.99
u003    logout   ok      0.00
EOF
```

## Running Different Scenarios

### Scenario 1: Small File Testing
```bash
java -Xmx256m -cp target/classes com.fanout.engine.Application config.json
```

### Scenario 2: Large File Processing
```bash
java -Xmx2048m -jar target/distributed-fanout-engine-1.0.0-jar-with-dependencies.jar large-config.json
```

### Scenario 3: Development/Debug
```bash
java -Xmx512m -Dlog.level=DEBUG -jar target/distributed-fanout-engine-1.0.0-jar-with-dependencies.jar
```

## Monitoring Output Explained

### Status Update
```
=== Status Update ===
Elapsed Time: 15s                          # How long since start
Total Processed: 1500                      # Total successful records
Total Failed: 3                            # Total failed records
Throughput: 100.00 records/sec             # Records per second
Queue Size: 245                            # Current queue depth
  [rest-api-sink] Success: 500, Failed: 1, Retries: 2
  [grpc-sink] Success: 500, Failed: 1, Retries: 1  
  [mq-sink] Success: 500, Failed: 1, Retries: 1
===================
```

### Final Statistics
```
╔════════════════════════════════════════╗
║        Fan-Out Engine Final Stats      ║
╚════════════════════════════════════════╝
Total Execution Time: 45s
Total Records Processed: 5000
Total Records Failed: 3
Overall Throughput: 111.11 records/sec

Sink: rest-api-sink (Rest API)
  ├─ Success: 2000
  ├─ Failed: 1
  └─ Retries: 3

Sink: grpc-sink (gRPC)
  ├─ Success: 2000
  ├─ Failed: 1
  └─ Retries: 2

Sink: mq-sink (Message Queue)
  ├─ Success: 1000
  ├─ Failed: 1
  └─ Retries: 1
```

## Troubleshooting

### Issue: "Configuration file not found"
```bash
# Make sure config.json is in current directory
ls -la config.json
# Or specify full path
java -jar app.jar /full/path/to/config.json
```

### Issue: "Unknown source format"
```bash
# Check sourceFormat in config.json
# Must be: csv, jsonl, or fixed-width
```

### Issue: "Source file not found"
```bash
# Verify sourceFile path
ls -la data/input.jsonl
# Use absolute path if relative doesn't work
```

### Issue: "Out of Memory"
```bash
# Increase heap size
java -Xmx1024m -jar app.jar  # Was: 512m

# Or reduce queue capacity in config
"queueCapacity": 1000  # Was: 5000
```

### Issue: Low throughput
```bash
# Increase thread pool size
"threadPoolSize": 16  # Was: 8

# Increase sink rate limits
"rateLimit": 1000  # Was: 100

# Increase queue capacity
"queueCapacity": 10000  # Was: 5000
```

## Testing

### Run Unit Tests
```bash
mvn test
```

### Run Specific Test
```bash
mvn test -Dtest=JsonTransformerTest
```

### Skip Tests During Build
```bash
mvn clean package -DskipTests
```

### Run with Coverage
```bash
mvn clean test jacoco:report
open target/site/jacoco/index.html
```

## Performance Tips

1. **Match threadPoolSize to CPU cores**: `Runtime.getRuntime().availableProcessors()`
2. **Tune queueCapacity**: Start with 2-5x of records/sec throughput
3. **Set appropriate rateLimits**: Based on downstream capacity
4. **Monitor heap usage**: Use `-Xmx` conservatively, scale up if needed
5. **Check network**: If sinks are remote, network bandwidth is bottleneck

## Next Steps

- Read [README.md](../README.md) for comprehensive documentation
- Check [ARCHITECTURE.md](ARCHITECTURE.md) for design details
- Review test files for usage examples
- Modify sample configs for your use case
