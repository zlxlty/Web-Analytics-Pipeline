# Pingora Analytics Pipeline

A high-performance, real-time web analytics pipeline built in Rust, featuring custom implementations of Kafka and Redis integrated with the Pingora proxy framework.

## 🚀 Features

- **Custom Kafka Implementation**: Distributed message queue with topic partitioning and offset management
- **Custom Redis Implementation**: In-memory data store with RESP protocol support
- **Pingora-based Gateway**: High-performance reverse proxy with analytics event production
- **Real-time Analytics**: Stream processing pipeline for web traffic analysis
- **Scalable Architecture**: Designed for horizontal scaling and high throughput

## 📋 Prerequisites

- Rust 1.70+ (with Cargo)
- Docker & Docker Compose (optional, for containerized deployment)

## 🏗️ Architecture

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐
│   Client    │────▶│   Pingora    │────▶│   Web App   │
└─────────────┘     │   Gateway    │     └─────────────┘
                    └──────┬───────┘
                           │ Events
                    ┌──────▼───────┐
                    │ Kafka Clone  │
                    └──────┬───────┘
                           │
                    ┌──────▼───────────┐
                    │    Analytics     │
                    │    Processor     │
                    └──────┬───────────┘
                           │
                    ┌──────▼───────┐     ┌─────────────┐
                    │ Redis Clone  │────▶│  Dashboard  │
                    └──────────────┘     │     API     │
                                         └─────────────┘
```

## 🚦 Quick Start

### 1. Clone the repository
```bash
git clone <repository-url>
cd Pingora
```

### 2. Build the project
```bash
cargo build --workspace
```

### 3. Run the services

Start each service in a separate terminal:

```bash
# Terminal 1: Kafka message broker
cargo run --bin kafka-clone

# Terminal 2: Redis data store
cargo run --bin redis-clone

# Terminal 3: Web application
cargo run --bin web-app

# Terminal 4: Analytics processor
cargo run --bin analytics-processor

# Terminal 5: Pingora gateway (starts last)
cargo run --bin pingora-gateway
```

### 4. Test the pipeline
```bash
# Send test requests
curl http://localhost:8080/

# View analytics dashboard
curl http://localhost:8081/metrics
```

## 🧪 Testing

### Run all tests
```bash
cargo test --workspace
```

### Run integration tests
```bash
./test_complete_pipeline.sh
```

### Load testing
```bash
# Using hey
hey -n 10000 -c 100 http://localhost:8080/

# Using wrk
wrk -t12 -c400 -d30s http://localhost:8080/
```

## 📦 Project Structure

```
pingora-analytics-pipeline/
├── pingora-gateway/      # Reverse proxy with event production
├── kafka-clone/          # Custom Kafka implementation
├── redis-clone/          # Custom Redis implementation
├── analytics-processor/  # Event consumer and aggregator
├── web-app/             # Backend service and dashboard API
├── kafka-client/        # Kafka client library
├── redis-client/        # Redis client library
└── Cargo.toml          # Workspace configuration
```

## 🔧 Configuration

Services can be configured using environment variables:

| Service | Environment Variable | Default | Description |
|---------|---------------------|---------|-------------|
| Pingora Gateway | `PROXY_PORT` | 8080 | Proxy listening port |
| Pingora Gateway | `BACKEND_URL` | http://localhost:8081 | Backend service URL |
| Kafka Clone | `KAFKA_PORT` | 9092 | Kafka broker port |
| Redis Clone | `REDIS_PORT` | 6379 | Redis server port |
| Web App | `WEB_PORT` | 8081 | Web application port |

## 🐳 Docker Deployment

```bash
# Build and run with Docker Compose
docker-compose up --build

# Scale analytics processors
docker-compose up --scale analytics-processor=3
```

## 📊 Monitoring

The system exposes metrics at the following endpoints:

- **Gateway Health**: `http://localhost:8080/health`
- **Analytics Metrics**: `http://localhost:8081/metrics`
- **Kafka Stats**: `http://localhost:9092/stats`
- **Redis Info**: `http://localhost:6379/info`

## 🛠️ Development

### Code formatting
```bash
cargo fmt --all
```

### Linting
```bash
cargo clippy --all-targets --all-features
```

### Documentation
```bash
cargo doc --workspace --open
```

## 📈 Performance

The pipeline is designed to handle:
- **Throughput**: 10,000+ requests/second
- **Latency**: < 10ms p99 for event processing
- **Scalability**: Horizontal scaling for all components

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- Built with [Pingora](https://github.com/cloudflare/pingora) - Cloudflare's async Rust framework
- Inspired by Apache Kafka and Redis architectures
- Rust async ecosystem (Tokio, async-std)