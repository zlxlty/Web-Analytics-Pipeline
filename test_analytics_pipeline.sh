#!/bin/bash

# Test the complete analytics pipeline

set -e

echo "🚀 Starting Analytics Pipeline Test"
echo "=================================="

# Create logs directory if it doesn't exist
LOG_DIR="logs"
mkdir -p "$LOG_DIR"
echo "📁 Log directory: $LOG_DIR"

# Kill any existing processes
echo "🧹 Cleaning up existing processes..."
pkill -f "kafka-clone" || true
pkill -f "redis-clone" || true
pkill -f "pingora-gateway" || true
pkill -f "analytics-processor" || true
pkill -f "web-app" || true
sleep 2

# Start services in order
echo "📦 Starting Kafka..."
cargo run --bin kafka-clone > "$LOG_DIR/kafka.log" 2>&1 &
KAFKA_PID=$!
sleep 3

echo "🗄️  Starting Redis..."
cargo run --bin redis-clone > "$LOG_DIR/redis.log" 2>&1 &
REDIS_PID=$!
sleep 2

echo "🌐 Starting Web App..."
cargo run --bin web-app > "$LOG_DIR/web-app.log" 2>&1 &
WEB_APP_PID=$!
sleep 2

echo "🔌 Starting Pingora Gateway..."
UPSTREAM_ADDR=127.0.0.1:3000 cargo run --bin pingora-gateway > "$LOG_DIR/gateway.log" 2>&1 &
GATEWAY_PID=$!
sleep 3

echo "📊 Starting Analytics Processor..."
cargo run --bin analytics-processor > "$LOG_DIR/analytics-processor.log" 2>&1 &
PROCESSOR_PID=$!
sleep 3

echo ""
echo "✅ All services started successfully!"
echo ""
echo "Service PIDs:"
echo "  Kafka: $KAFKA_PID"
echo "  Redis: $REDIS_PID"
echo "  Web App: $WEB_APP_PID"
echo "  Gateway: $GATEWAY_PID"
echo "  Analytics Processor: $PROCESSOR_PID"
echo ""

# Test function
test_endpoint() {
    local path=$1
    local method=${2:-GET}
    local data=${3:-}
    
    echo -n "Testing $method $path..."
    
    if [ -z "$data" ]; then
        response=$(curl -s -w "\n%{http_code}" -X $method http://localhost:8080$path 2>/dev/null || echo "FAILED")
    else
        response=$(curl -s -w "\n%{http_code}" -X $method http://localhost:8080$path \
            -H "Content-Type: application/json" \
            -d "$data" 2>/dev/null || echo "FAILED")
    fi
    
    if [ "$response" == "FAILED" ]; then
        echo " ❌ Failed to connect"
        return 1
    fi
    
    status_code=$(echo "$response" | tail -n1)
    # Get all lines except the last one (portable way)
    body=$(echo "$response" | sed '$d')
    
    if [ "$status_code" -ge 200 ] && [ "$status_code" -lt 300 ]; then
        echo " ✅ Status: $status_code"
    else
        echo " ⚠️  Status: $status_code"
    fi
}

echo "🧪 Running API Tests..."
echo "====================="

# Test various endpoints
test_endpoint "/"
test_endpoint "/api/users"
test_endpoint "/api/users" "POST" '{"username": "test1", "email": "test1@example.com"}'
test_endpoint "/api/users/1"
test_endpoint "/api/users" "POST" '{"username": "test2", "email": "test2@example.com"}'
test_endpoint "/api/users/2"
test_endpoint "/nonexistent" # Should generate 404

# Generate some load
echo ""
echo "🔥 Generating load..."
for i in {1..20}; do
    curl -s http://localhost:8080/ > /dev/null 2>&1 &
    curl -s http://localhost:8080/api/users > /dev/null 2>&1 &
done
wait

# Wait for analytics to process
echo "⏳ Waiting for analytics processing..."
sleep 15

echo ""
echo "📊 Checking Analytics Data in Redis..."
echo "===================================="

# Function to query Redis
query_redis() {
    local key=$1
    echo -n "Checking $key: "
    echo "GET $key" | nc localhost 6379 | tail -n1
}

# Check various analytics keys
echo "Request counts:"
query_redis "analytics:path:/"
query_redis "analytics:path:/api/users"

echo ""
echo "Status code counts:"
query_redis "analytics:status:200"
query_redis "analytics:status:404"

echo ""
echo "User agent counts:"
query_redis "analytics:ua:Other"

echo ""
echo "📋 Service Logs Preview:"
echo "======================="
echo "Gateway logs (last 5 lines):"
tail -n 5 "$LOG_DIR/gateway.log" || echo "No logs available"

echo ""
echo "Analytics Processor logs (last 5 lines):"
tail -n 5 "$LOG_DIR/analytics-processor.log" || echo "No logs available"

echo ""
echo "🧹 Cleanup (press Ctrl+C to keep services running)..."
read -t 10 -p "Stopping services in 10 seconds..." || true
echo ""

# Cleanup
kill $KAFKA_PID $REDIS_PID $WEB_APP_PID $GATEWAY_PID $PROCESSOR_PID 2>/dev/null || true
sleep 2
pkill -f "kafka-clone" || true
pkill -f "redis-clone" || true
pkill -f "pingora-gateway" || true
pkill -f "analytics-processor" || true
pkill -f "web-app" || true

echo "✅ Test completed!"