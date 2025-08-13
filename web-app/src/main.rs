use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::Json,
    routing::{get, post},
    Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tower_http::trace::TraceLayer;
use tracing::{info, Level};
use tracing_subscriber::FmtSubscriber;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Product {
    id: String,
    name: String,
    description: String,
    price: f64,
    stock: u32,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct User {
    id: String,
    username: String,
    email: String,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Order {
    id: String,
    user_id: String,
    product_id: String,
    quantity: u32,
    total: f64,
    created_at: DateTime<Utc>,
}

#[derive(Clone)]
struct AppState {
    products: Arc<RwLock<HashMap<String, Product>>>,
    users: Arc<RwLock<HashMap<String, User>>>,
    orders: Arc<RwLock<HashMap<String, Order>>>,
    redis_client: Option<Arc<redis_client::RedisClient>>,
}

impl AppState {
    fn new() -> Self {
        let mut products = HashMap::new();

        // Add some sample products
        let sample_products = vec![
            Product {
                id: "p1".to_string(),
                name: "Laptop".to_string(),
                description: "High-performance laptop".to_string(),
                price: 999.99,
                stock: 50,
                created_at: Utc::now(),
            },
            Product {
                id: "p2".to_string(),
                name: "Mouse".to_string(),
                description: "Wireless mouse".to_string(),
                price: 29.99,
                stock: 200,
                created_at: Utc::now(),
            },
            Product {
                id: "p3".to_string(),
                name: "Keyboard".to_string(),
                description: "Mechanical keyboard".to_string(),
                price: 79.99,
                stock: 100,
                created_at: Utc::now(),
            },
        ];

        for product in sample_products {
            products.insert(product.id.clone(), product);
        }

        // Try to connect to Redis
        let redis_client = None; // Will enable when Redis is running
        info!("Redis connection disabled for now");

        Self {
            products: Arc::new(RwLock::new(products)),
            users: Arc::new(RwLock::new(HashMap::new())),
            orders: Arc::new(RwLock::new(HashMap::new())),
            redis_client,
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    let app_state = AppState::new();

    // Build the router
    let app = Router::new()
        // Health check endpoint
        .route("/health", get(health_check))
        // Product endpoints
        .route("/api/products", get(list_products).post(create_product))
        .route("/api/products/:id", get(get_product))
        // User endpoints
        .route("/api/users", get(list_users).post(create_user))
        .route("/api/users/:id", get(get_user))
        // Order endpoints
        .route("/api/orders", get(list_orders).post(create_order))
        .route("/api/orders/:id", get(get_order))
        // Analytics dashboard endpoints (to be implemented)
        .route("/api/analytics/overview", get(analytics_overview))
        .route("/api/analytics/pageviews", get(analytics_pageviews))
        .route("/api/analytics/users", get(analytics_users))
        .route("/api/analytics/performance", get(analytics_performance))
        // Add middleware
        .layer(TraceLayer::new_for_http())
        .with_state(app_state);

    let addr = "0.0.0.0:8080";
    info!("Web application listening on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

// Health check endpoint
async fn health_check() -> Json<HashMap<String, String>> {
    let mut response = HashMap::new();
    response.insert("status".to_string(), "healthy".to_string());
    response.insert("service".to_string(), "web-app".to_string());
    Json(response)
}

// Product endpoints
async fn list_products(State(state): State<AppState>) -> Json<Vec<Product>> {
    let products = state.products.read().await;
    Json(products.values().cloned().collect())
}

async fn get_product(
    Path(id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<Product>, StatusCode> {
    let products = state.products.read().await;
    products
        .get(&id)
        .cloned()
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

#[derive(Deserialize)]
struct CreateProductRequest {
    name: String,
    description: String,
    price: f64,
    stock: u32,
}

async fn create_product(
    State(state): State<AppState>,
    Json(req): Json<CreateProductRequest>,
) -> (StatusCode, Json<Product>) {
    let product = Product {
        id: Uuid::new_v4().to_string(),
        name: req.name,
        description: req.description,
        price: req.price,
        stock: req.stock,
        created_at: Utc::now(),
    };

    let mut products = state.products.write().await;
    products.insert(product.id.clone(), product.clone());

    (StatusCode::CREATED, Json(product))
}

// User endpoints
async fn list_users(State(state): State<AppState>) -> Json<Vec<User>> {
    let users = state.users.read().await;
    Json(users.values().cloned().collect())
}

async fn get_user(
    Path(id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<User>, StatusCode> {
    let users = state.users.read().await;
    users
        .get(&id)
        .cloned()
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

#[derive(Deserialize)]
struct CreateUserRequest {
    username: String,
    email: String,
}

async fn create_user(
    State(state): State<AppState>,
    Json(req): Json<CreateUserRequest>,
) -> (StatusCode, Json<User>) {
    let user = User {
        id: Uuid::new_v4().to_string(),
        username: req.username,
        email: req.email,
        created_at: Utc::now(),
    };

    let mut users = state.users.write().await;
    users.insert(user.id.clone(), user.clone());

    (StatusCode::CREATED, Json(user))
}

// Order endpoints
async fn list_orders(State(state): State<AppState>) -> Json<Vec<Order>> {
    let orders = state.orders.read().await;
    Json(orders.values().cloned().collect())
}

async fn get_order(
    Path(id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<Order>, StatusCode> {
    let orders = state.orders.read().await;
    orders
        .get(&id)
        .cloned()
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

#[derive(Deserialize)]
struct CreateOrderRequest {
    user_id: String,
    product_id: String,
    quantity: u32,
}

async fn create_order(
    State(state): State<AppState>,
    Json(req): Json<CreateOrderRequest>,
) -> Result<(StatusCode, Json<Order>), StatusCode> {
    // Validate user exists
    let users = state.users.read().await;
    if !users.contains_key(&req.user_id) {
        return Err(StatusCode::BAD_REQUEST);
    }
    drop(users);

    // Validate product exists and has sufficient stock
    let mut products = state.products.write().await;
    let product = products
        .get_mut(&req.product_id)
        .ok_or(StatusCode::BAD_REQUEST)?;

    if product.stock < req.quantity {
        return Err(StatusCode::BAD_REQUEST);
    }

    let total = product.price * req.quantity as f64;
    product.stock -= req.quantity;
    drop(products);

    let order = Order {
        id: Uuid::new_v4().to_string(),
        user_id: req.user_id,
        product_id: req.product_id,
        quantity: req.quantity,
        total,
        created_at: Utc::now(),
    };

    let mut orders = state.orders.write().await;
    orders.insert(order.id.clone(), order.clone());

    Ok((StatusCode::CREATED, Json(order)))
}

// Analytics endpoints (placeholder implementations)
#[derive(Serialize)]
struct AnalyticsOverview {
    total_pageviews: u64,
    unique_visitors: u64,
    avg_response_time: f64,
    error_rate: f64,
}

async fn analytics_overview(State(state): State<AppState>) -> Json<AnalyticsOverview> {
    // TODO: Fetch from Redis once analytics processor is running
    if let Some(ref _client) = state.redis_client {
        // Will implement Redis queries here
    }

    // Return mock data for now
    Json(AnalyticsOverview {
        total_pageviews: 1234567,
        unique_visitors: 98765,
        avg_response_time: 145.5,
        error_rate: 0.23,
    })
}

#[derive(Serialize)]
struct PageviewData {
    timestamp: DateTime<Utc>,
    path: String,
    count: u64,
}

#[derive(Deserialize)]
struct TimeRangeQuery {
    start: Option<DateTime<Utc>>,
    end: Option<DateTime<Utc>>,
    interval: Option<String>, // "minute", "hour", "day"
}

async fn analytics_pageviews(
    Query(_params): Query<TimeRangeQuery>,
    State(_state): State<AppState>,
) -> Json<Vec<PageviewData>> {
    // TODO: Implement Redis queries
    Json(vec![])
}

#[derive(Serialize)]
struct UserAnalytics {
    new_users: u64,
    returning_users: u64,
    avg_session_duration: f64,
}

async fn analytics_users(State(_state): State<AppState>) -> Json<UserAnalytics> {
    Json(UserAnalytics {
        new_users: 543,
        returning_users: 8901,
        avg_session_duration: 234.5,
    })
}

#[derive(Serialize)]
struct PerformanceMetrics {
    endpoint: String,
    avg_response_time: f64,
    p95_response_time: f64,
    p99_response_time: f64,
    requests_per_second: f64,
}

async fn analytics_performance(State(_state): State<AppState>) -> Json<Vec<PerformanceMetrics>> {
    Json(vec![
        PerformanceMetrics {
            endpoint: "/api/products".to_string(),
            avg_response_time: 23.5,
            p95_response_time: 45.2,
            p99_response_time: 89.7,
            requests_per_second: 1234.5,
        },
        PerformanceMetrics {
            endpoint: "/api/users".to_string(),
            avg_response_time: 18.3,
            p95_response_time: 34.1,
            p99_response_time: 67.9,
            requests_per_second: 567.8,
        },
    ])
}
