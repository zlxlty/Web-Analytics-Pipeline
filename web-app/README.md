# Web Application

A sample e-commerce web application that serves as the backend for the Pingora analytics pipeline. This application provides REST APIs for products, users, orders, and analytics dashboards.

## Features

- **Product Management**: Create and list products with inventory tracking
- **User Management**: Create and manage users
- **Order Processing**: Create orders with stock validation
- **Analytics Dashboard**: Endpoints for viewing aggregated metrics (pageviews, users, performance)
- **Health Check**: Monitoring endpoint for service health

## API Endpoints

### Core Business APIs

- `GET /health` - Health check endpoint
- `GET /api/products` - List all products
- `POST /api/products` - Create a new product
- `GET /api/products/:id` - Get product by ID
- `GET /api/users` - List all users
- `POST /api/users` - Create a new user
- `GET /api/users/:id` - Get user by ID
- `GET /api/orders` - List all orders
- `POST /api/orders` - Create a new order
- `GET /api/orders/:id` - Get order by ID

### Analytics Dashboard APIs

- `GET /api/analytics/overview` - Overall metrics summary
- `GET /api/analytics/pageviews` - Pageview statistics over time
- `GET /api/analytics/users` - User analytics (new vs returning)
- `GET /api/analytics/performance` - Performance metrics by endpoint

## Running the Application

```bash
cargo run --bin web-app
```

The application will start on `http://localhost:8080`

## Testing the API

Use the provided test script:

```bash
./test_api.sh
```

Or test manually with curl:

```bash
# Health check
curl http://localhost:8080/health

# List products
curl http://localhost:8080/api/products

# Create a user
curl -X POST http://localhost:8080/api/users \
  -H "Content-Type: application/json" \
  -d '{"username": "john", "email": "john@example.com"}'

# Create an order
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"user_id": "USER_ID", "product_id": "p1", "quantity": 1}'
```

## Configuration

- **Port**: 8080 (default)
- **Redis Connection**: Connects to `127.0.0.1:6379` (optional, for analytics data)

## Integration with Analytics Pipeline

This web application integrates with the analytics pipeline:

1. **Pingora Gateway** proxies requests to this application
2. **Analytics events** are generated for each request
3. **Analytics Processor** aggregates metrics and stores them in Redis
4. **Dashboard APIs** read aggregated data from Redis for visualization

Currently, the analytics endpoints return mock data. Once the full pipeline is running, they will query real metrics from Redis.