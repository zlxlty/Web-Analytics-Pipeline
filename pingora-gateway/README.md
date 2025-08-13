# Pingora Gateway

A high-performance reverse proxy built with Pingora that intercepts HTTP requests, proxies them to backend services, and produces analytics events to Kafka.

## Features

- **Reverse Proxy**: Routes requests to upstream web application servers
- **Load Balancing**: Round-robin load balancing across multiple upstream servers
- **Health Checks**: Automatic health checking of upstream servers
- **Request Tracking**: Assigns unique request IDs for tracing
- **Analytics Events**: Captures detailed request/response metrics and sends to Kafka
- **Performance Monitoring**: Tracks response times and status codes
- **Header Enrichment**: Adds X-Request-ID and X-Forwarded-For headers

## Analytics Event Structure

Each request generates an analytics event with the following data:

```json
{
  "event_id": "unique-request-id",
  "timestamp": "2025-01-01T12:00:00Z",
  "method": "GET",
  "path": "/api/products",
  "status_code": 200,
  "response_time_ms": 45,
  "client_ip": "192.168.1.1:12345",
  "user_agent": "Mozilla/5.0...",
  "referer": "https://example.com",
  "bytes_sent": 1024,
  "bytes_received": 256,
  "upstream_addr": "127.0.0.1:8080",
  "request_headers": [...],
  "response_headers": [...]
}
```

## Configuration

Environment variables:
- `GATEWAY_ADDR`: Gateway listening address (default: `0.0.0.0:8888`)
- `KAFKA_ADDR`: Kafka broker address (default: `127.0.0.1:9092`)

## Running the Gateway

```bash
# Start with default settings
cargo run --bin pingora-gateway

# Or with custom settings
GATEWAY_ADDR=0.0.0.0:80 KAFKA_ADDR=kafka:9092 cargo run --bin pingora-gateway
```

## Architecture

```
Client Request → Pingora Gateway → Web Application
                       ↓
                 Analytics Event → Kafka
```

The gateway:
1. Receives client requests
2. Adds tracking headers (X-Request-ID)
3. Forwards to upstream servers
4. Captures response metrics
5. Sends analytics events to Kafka
6. Returns response to client

## Integration

The gateway integrates with:
- **Web Application**: Proxies requests to `127.0.0.1:8080` by default
- **Kafka**: Sends events to the `analytics-events` topic
- **Analytics Processor**: Consumes events from Kafka for aggregation

## Testing

Test the gateway with curl:

```bash
# Make a request through the gateway
curl -v http://localhost:8888/health

# Check for added headers
curl -I http://localhost:8888/api/products | grep X-Request-ID
```

## Load Balancing

The gateway supports multiple upstream servers. To add more backends, modify the `AnalyticsGateway::new()` method:

```rust
let upstreams = LoadBalancer::<RoundRobin>::try_from_iter([
    "127.0.0.1:8080",
    "127.0.0.1:8081",
    "127.0.0.1:8082",
])
```

## Performance

- Built on Pingora for high performance
- Asynchronous event publishing (non-blocking)
- Connection pooling to upstream servers
- Minimal request processing overhead