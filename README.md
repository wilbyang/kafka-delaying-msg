# Delayed Message Service

A high-performance delayed message relay service built with Go. It uses a hierarchical timing wheel algorithm for efficient scheduling and BoltDB for persistent storage, ensuring no message loss across restarts.

## Features

- **Hierarchical Timing Wheel**: 4-level wheel (second/minute/hour/day) supporting delays up to 7 days with 1-second precision
- **Persistent Storage**: BoltDB-based storage ensures messages survive service restarts
- **At-Least-Once Delivery**: Messages are persisted before acknowledgment, guaranteeing delivery
- **Kafka Integration**: Consumes from delay topic, produces to target topics
- **Graceful Shutdown**: Proper cleanup of in-flight messages on termination
- **High Throughput**: Worker pool executor for parallel message delivery

## Architecture

```
┌─────────────────┐
│  Kafka Consumer │ (delay-topic)
└────────┬────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│              Scheduler                   │
│  - Validates delay (max 7 days)         │
│  - Generates unique Snowflake ID        │
└───────┬─────────────────┬───────────────┘
        │                 │
        ▼                 ▼
┌──────────────┐   ┌─────────────────┐
│   BoltDB     │   │  Timing Wheel   │
│  (Persist)   │   │  (Schedule)     │
└──────────────┘   └────────┬────────┘
                            │
                    (tick every 1s)
                            │
                            ▼
                   ┌────────────────┐
                   │    Executor    │
                   │ (Worker Pool)  │
                   └────────┬───────┘
                            │
                            ▼
                   ┌────────────────┐
                   │ Kafka Producer │ (target-topic)
                   └────────────────┘
```

### Timing Wheel Structure

| Level | Slots | Interval | Coverage    |
|-------|-------|----------|-------------|
| 0     | 60    | 1 sec    | 0-59 sec    |
| 1     | 60    | 1 min    | 1-59 min    |
| 2     | 24    | 1 hour   | 1-23 hours  |
| 3     | 7     | 1 day    | 1-6 days    |

**Maximum delay**: 604,799 seconds (~7 days)

## Installation

### Prerequisites

- Go 1.21 or later
- Kafka cluster (for production use)

### Build

```bash
git clone <repository-url>
cd delaying-msg-go
go build -o delaying-msg-server ./cmd/server
```

## Configuration

Create a `config.yaml` file:

```yaml
storage:
  db_path: "./data/delayed.db"

kafka:
  brokers:
    - "localhost:9092"
  delay_topic: "delayed-messages"
  consumer_group: "delayed-msg-group"

scheduler:
  executor_workers: 10
  executor_queue_size: 1000
  max_retry: 3
  retry_backoff_ms: 1000
  node_id: 0

logging:
  level: "info"  # debug, info, warn, error
```

### Configuration Options

| Option | Description | Default |
|--------|-------------|---------|
| `storage.db_path` | Path to BoltDB file | `./data/delayed.db` |
| `kafka.brokers` | Kafka broker addresses | `["localhost:9092"]` |
| `kafka.delay_topic` | Topic to consume delayed messages from | `delayed-messages` |
| `kafka.consumer_group` | Kafka consumer group ID | `delayed-msg-group` |
| `scheduler.executor_workers` | Number of executor worker goroutines | `10` |
| `scheduler.executor_queue_size` | Size of executor task queue | `1000` |
| `scheduler.max_retry` | Max retries for failed deliveries | `3` |
| `scheduler.retry_backoff_ms` | Retry backoff in milliseconds | `1000` |
| `scheduler.node_id` | Unique node ID for Snowflake (0-1023) | `0` |
| `logging.level` | Log level | `info` |

## Usage

### Running the Service

```bash
./delaying-msg-server -config config.yaml
```

Or with default configuration:

```bash
./delaying-msg-server
```

### Message Format

Send messages to the delay topic with JSON format:

```json
{
  "target_topic": "orders-processed",
  "payload": "base64-encoded-or-raw-bytes",
  "delay_seconds": 300,
  "key": "optional-kafka-key",
  "headers": {
    "custom-header": "value"
  }
}
```

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `target_topic` | string | Yes | Kafka topic to deliver the message to |
| `payload` | bytes | Yes | Message payload (will be delivered as-is) |
| `delay_seconds` | int64 | Yes | Delay in seconds (0 to 604799) |
| `key` | string | No | Kafka message key for partitioning |
| `headers` | map | No | Custom headers to include in delivered message |

### Example: Producing a Delayed Message

Using `kafka-console-producer`:

```bash
echo '{"target_topic":"my-topic","payload":"SGVsbG8gV29ybGQ=","delay_seconds":60}' | \
  kafka-console-producer --broker-list localhost:9092 --topic delayed-messages
```

Using Go:

```go
msg := map[string]interface{}{
    "target_topic":  "notifications",
    "payload":       []byte("Hello after 5 minutes"),
    "delay_seconds": 300,
    "key":           "user-123",
}
data, _ := json.Marshal(msg)
// Send to "delayed-messages" topic
```

## How It Works

1. **Message Ingestion**: Consumer reads messages from the delay topic
2. **Validation**: Delay is validated (must be 0 to 604,799 seconds)
3. **Persistence**: Message is stored in BoltDB with a unique Snowflake ID
4. **Scheduling**: Task is added to the appropriate timing wheel level
5. **Kafka Offset Commit**: Only after successful persistence
6. **Tick Processing**: Every second, the wheel advances and fires due tasks
7. **Cascading**: Higher-level slots cascade down when their time arrives
8. **Execution**: Workers read messages from BoltDB and send to Kafka
9. **Cleanup**: Successfully delivered messages are deleted from storage

### Crash Recovery

On startup, the service:
1. Scans all messages from BoltDB
2. Calculates remaining delay for each message
3. Re-adds tasks to the timing wheel
4. Resumes normal operation

Messages that were due during downtime are delivered immediately.

## Development

### Project Structure

```
delaying-msg-go/
├── cmd/server/main.go           # Entry point
├── config/config.go             # Configuration loading
├── internal/
│   ├── timingwheel/
│   │   ├── wheel.go             # Timing wheel implementation
│   │   ├── slot.go              # Slot data structure
│   │   ├── task.go              # Task representation
│   │   └── wheel_test.go        # Tests
│   ├── storage/
│   │   ├── storage.go           # Storage interface
│   │   ├── boltdb.go            # BoltDB implementation
│   │   ├── recovery.go          # Recovery logic
│   │   └── boltdb_test.go       # Tests
│   ├── kafka/
│   │   ├── consumer.go          # Kafka consumer
│   │   └── producer.go          # Kafka producer
│   ├── scheduler/
│   │   ├── scheduler.go         # Main orchestrator
│   │   ├── ticker.go            # Tick management
│   │   └── executor.go          # Task execution
│   └── proto/
│       ├── message.proto        # Message schema
│       └── message.go           # Go struct
└── pkg/utils/
    └── snowflake.go             # ID generator
```

### Running Tests

```bash
go test ./... -v
```

### Building

```bash
go build ./...
```

## Performance Considerations

- **Timing Wheel**: O(1) for add/remove/fire operations
- **BoltDB**: Embedded database with B+tree, efficient for sequential writes
- **Worker Pool**: Configurable parallelism for Kafka producers
- **Memory**: Timing wheel stores only task IDs; full messages stay in BoltDB

### Tuning

For high throughput:
- Increase `executor_workers` for more parallel deliveries
- Increase `executor_queue_size` if tasks queue up
- Use multiple instances with different `node_id` for horizontal scaling

## Limitations

- Maximum delay: 7 days (604,799 seconds)
- Minimum precision: 1 second
- Single-node deployment (horizontal scaling requires partitioning)

## License

MIT
