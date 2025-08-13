use axum::{
    extract::{ConnectInfo, OriginalUri, Request, State},
    http::{header, HeaderMap},
    middleware::{self, Next},
    response::IntoResponse,
    routing::{any, get},
    Json, Router,
};
use kafka_client::{KafkaClientBuilder, ProducerConfig};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tower_http::trace::TraceLayer;
use tracing::info;
use uuid::Uuid;
use chrono::Utc;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AnalyticsEvent {
    event_id: String,
    timestamp: String,
    method: String,
    path: String,
    query: Option<String>,
    status_code: u16,
    response_time_ms: u64,
    client_ip: String,
    user_agent: Option<String>,
    referer: Option<String>,
    content_length: Option<u64>,
    upstream_addr: String,
}

#[derive(Clone)]
struct AppState {
    // Using Arc directly since Producer already handles thread safety internally
    producer: Arc<kafka_client::Producer>,
    upstream_base: String,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_target(false)
        .init();
    
    info!("Starting working gateway...");
    
    let kafka_addr = std::env::var("KAFKA_ADDR").unwrap_or_else(|_| "127.0.0.1:9092".to_string());
    let upstream_base = std::env::var("UPSTREAM_BASE").unwrap_or_else(|_| "http://127.0.0.1:8080".to_string());
    
    info!("Kafka broker: {}", kafka_addr);
    info!("Upstream base: {}", upstream_base);
    
    // Create producer with custom config for better reliability
    let producer_config = ProducerConfig {
        batch_size: 16384,   // Default batching
        linger_ms: 10,       // Very short linger for near-realtime
        compression: None,
        acks: 1,
        retries: 3,
    };
    
    let producer = KafkaClientBuilder::new()
        .broker(&kafka_addr)
        .build_producer_with_config(producer_config);
    
    // Test the producer
    info!("Testing Kafka producer...");
    let test_event = serde_json::json!({
        "event_id": "gateway-working-startup",
        "timestamp": Utc::now().to_rfc3339(),
        "method": "STARTUP",
        "path": "/gateway/startup",
        "status_code": 0,
        "response_time_ms": 0,
        "client_ip": "gateway",
        "upstream_addr": upstream_base.clone()
    });
    
    producer.send(
        "analytics-events".to_string(), 
        None, 
        serde_json::to_vec(&test_event).unwrap()
    ).await.expect("Failed to send test event");
    
    producer.flush().await.expect("Failed to flush test event");
    info!("✓ Kafka producer test successful");
    
    let app_state = AppState {
        producer: Arc::new(producer),
        upstream_base,
    };
    
    let app = Router::new()
        .route("/health", get(health_check))
        .fallback(any(proxy_request))
        .layer(middleware::from_fn_with_state(app_state.clone(), analytics_middleware))
        .layer(TraceLayer::new_for_http())
        .with_state(app_state);
    
    let gateway_addr = std::env::var("GATEWAY_ADDR").unwrap_or_else(|_| "0.0.0.0:8888".to_string());
    let listener = tokio::net::TcpListener::bind(&gateway_addr).await.unwrap();
    info!("Gateway listening on {}", gateway_addr);
    
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>()
    )
    .await
    .unwrap();
}

async fn health_check() -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "healthy",
        "service": "pingora-gateway-working"
    }))
}

async fn analytics_middleware(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    OriginalUri(uri): OriginalUri,
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> impl IntoResponse {
    let start_time = Instant::now();
    let event_id = Uuid::new_v4().to_string();
    let method = request.method().to_string();
    let path = uri.path().to_string();
    let query = uri.query().map(|q| q.to_string());
    
    // Extract headers for analytics
    let user_agent = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    
    let referer = headers
        .get(header::REFERER)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    
    let content_length = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());
    
    // Process request
    let response = next.run(request).await;
    let elapsed = start_time.elapsed();
    let status_code = response.status().as_u16();
    
    // Create analytics event
    let event = AnalyticsEvent {
        event_id,
        timestamp: Utc::now().to_rfc3339(),
        method: method.clone(),
        path: path.clone(),
        query,
        status_code,
        response_time_ms: elapsed.as_millis() as u64,
        client_ip: addr.to_string(),
        user_agent,
        referer,
        content_length,
        upstream_addr: state.upstream_base.clone(),
    };
    
    // Send analytics event - use the producer directly without additional locking
    let producer = state.producer.clone();
    let event_json = serde_json::to_vec(&event).unwrap();
    
    // Fire and forget - but ensure we're using the producer correctly
    tokio::spawn(async move {
        match producer.send("analytics-events".to_string(), None, event_json).await {
            Ok(_) => {
                // For important events, we can force flush
                // For high throughput, rely on automatic batching
                if method == "POST" || status_code >= 400 {
                    let _ = producer.flush().await;
                }
            }
            Err(e) => tracing::error!("Failed to send analytics: {}", e),
        }
    });
    
    response
}

async fn proxy_request(
    State(state): State<AppState>,
    uri: OriginalUri,
    headers: HeaderMap,
    method: axum::http::Method,
    body: axum::body::Body,
) -> Result<impl IntoResponse, axum::http::StatusCode> {
    let upstream_url = format!("{}{}", state.upstream_base, uri.0);
    
    // Convert method
    let req_method = match method.as_str() {
        "GET" => reqwest::Method::GET,
        "POST" => reqwest::Method::POST,
        "PUT" => reqwest::Method::PUT,
        "DELETE" => reqwest::Method::DELETE,
        "HEAD" => reqwest::Method::HEAD,
        "OPTIONS" => reqwest::Method::OPTIONS,
        "PATCH" => reqwest::Method::PATCH,
        _ => return Err(axum::http::StatusCode::METHOD_NOT_ALLOWED),
    };
    
    // Build request
    let client = reqwest::Client::new();
    let mut req = client.request(req_method, &upstream_url);
    
    // Forward headers (skip Host header)
    for (name, value) in headers.iter() {
        if name != header::HOST {
            if let Ok(name_str) = name.as_str().parse::<reqwest::header::HeaderName>() {
                if let Ok(value_bytes) = value.to_str() {
                    req = req.header(name_str, value_bytes);
                }
            }
        }
    }
    
    // Send request with body
    let body_bytes = axum::body::to_bytes(body, usize::MAX).await
        .map_err(|_| axum::http::StatusCode::BAD_REQUEST)?;
    
    let resp = req
        .body(body_bytes)
        .send()
        .await
        .map_err(|_| axum::http::StatusCode::BAD_GATEWAY)?;
    
    // Convert response
    let status = axum::http::StatusCode::from_u16(resp.status().as_u16())
        .unwrap_or(axum::http::StatusCode::BAD_GATEWAY);
    
    let body = resp.bytes().await
        .map_err(|_| axum::http::StatusCode::BAD_GATEWAY)?;
    
    Ok((status, body))
}