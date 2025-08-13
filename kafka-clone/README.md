# Kafka Clone

A high-performance, distributed message queue implementation in Rust that follows Kafka's design principles. This implementation provides core Kafka functionality including topics, partitions, producers, consumers, and consumer groups.

## Features

- **Topics and Partitions**: Create topics with configurable partition counts
- **Producer API**: Async message publishing with batching support
- **Consumer API**: Pull-based consumption with offset management
- **Consumer Groups**: Automatic partition assignment and rebalancing
- **Offset Management**: Commit and fetch offsets for exactly-once semantics
- **Binary Protocol**: Efficient binary protocol for client-server communication
- **High Performance**: Built with Tokio for async I/O and minimal latency

## Architecture

The Kafka clone consists of:

1. **Broker**: The server that stores messages and handles client requests
2. **Topics**: Logical categories for messages, divided into partitions
3. **Partitions**: Ordered, immutable sequences of messages
4. **Producers**: Clients that publish messages to topics
5. **Consumers**: Clients that read messages from topics
6. **Consumer Groups**: Coordinated consumers that share partition assignments

## Usage

### Starting the Broker

```bash
cargo run --bin kafka-clone
```

The broker will start on `127.0.0.1:9092` by default. You can configure this with environment variables:

```bash
KAFKA_HOST=0.0.0.0 KAFKA_PORT=9092 cargo run --bin kafka-clone
```

### Basic Example

```rust
use kafka_client::{AdminClient, KafkaClientBuilder};

#[tokio::main]
async fn main() -> Result<()> {
    // Create a topic
    let admin = AdminClient::new("127.0.0.1:9092".to_string());
    admin.create_topic("events".to_string(), 3, 1).await?;
    
    // Create a producer
    let producer = KafkaClientBuilder::new()
        .broker("127.0.0.1:9092")
        .build_producer();
    
    // Send messages
    producer.send("events".to_string(), 
                  Some(b"key1".to_vec()), 
                  b"Hello, Kafka!".to_vec()).await?;
    producer.flush().await?;
    
    // Create a consumer
    let consumer = KafkaClientBuilder::new()
        .broker("127.0.0.1:9092")
        .build_consumer("my-group".to_string());
    
    // Subscribe and consume
    consumer.subscribe(vec!["events".to_string()]).await?;
    let messages = consumer.poll(1000).await?;
    
    for msg in messages {
        println!("Received: {:?}", String::from_utf8_lossy(&msg.value));
    }
    
    consumer.commit().await?;
    Ok(())
}
```

### Producer Configuration

```rust
use kafka_client::{ProducerConfig, KafkaClientBuilder};

let config = ProducerConfig {
    batch_size: 16384,      // Batch size in bytes
    linger_ms: 100,         // Time to wait for batching
    compression: None,      // Compression type (future)
    acks: 1,               // Acknowledgment level
    retries: 3,            // Number of retries
};

let producer = KafkaClientBuilder::new()
    .broker("127.0.0.1:9092")
    .build_producer_with_config(config);
```

### Consumer Configuration

```rust
use kafka_client::{ConsumerConfig, KafkaClientBuilder};

let config = ConsumerConfig {
    group_id: "my-group".to_string(),
    enable_auto_commit: true,
    auto_commit_interval_ms: 5000,
    session_timeout_ms: 10000,
    heartbeat_interval_ms: 3000,
    max_poll_records: 500,
    fetch_min_bytes: 1,
    fetch_max_wait_ms: 500,
};

let consumer = KafkaClientBuilder::new()
    .broker("127.0.0.1:9092")
    .build_consumer_with_config(config);
```

## Running Examples

```bash
# Terminal 1: Start the broker
cargo run --bin kafka-clone

# Terminal 2: Run basic example
cargo run --example basic_usage

# Terminal 3: Run consumer groups example
cargo run --example consumer_groups
```

## Testing

Run the test suite:

```bash
# Unit tests
cargo test -p kafka-clone

# Integration tests (requires broker to be running)
cargo test --test integration_test
```

## Performance Considerations

- Messages are stored in memory (no persistence yet)
- Batching reduces network overhead for high-throughput scenarios
- Consumer groups distribute load across multiple consumers
- Partition assignment uses simple round-robin for load balancing

## Future Enhancements

- Persistent storage with log segments
- Message compression (gzip, snappy, lz4)
- Replication for fault tolerance
- Transactions and exactly-once semantics
- Admin APIs for cluster management
- Metrics and monitoring