# Redis Clone

A lightweight Redis-compatible server implementation in Rust, supporting the RESP protocol and core Redis commands.

## Features

- Full RESP (Redis Serialization Protocol) implementation
- Async/await architecture using Tokio
- Thread-safe storage with read-write locks
- Supports core Redis commands:
  - `PING` - Connection testing
  - `GET`/`SET` - String operations
  - `INCR` - Atomic increment
  - `HGET`/`HSET` - Hash operations
  - `DEL` - Key deletion
  - `COMMAND` - Command information

## Running the Server

```bash
cargo run -p redis-clone
```

The server listens on `127.0.0.1:6379` by default.

## Testing

Run the unit tests:

```bash
cargo test -p redis-clone
```

Connect with redis-cli:

```bash
redis-cli
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET mykey "Hello"
OK
127.0.0.1:6379> GET mykey
"Hello"
```

## Architecture

- `resp.rs` - RESP protocol parser and encoder
- `storage.rs` - In-memory storage engine
- `command.rs` - Command handler and business logic
- `main.rs` - TCP server and connection handling