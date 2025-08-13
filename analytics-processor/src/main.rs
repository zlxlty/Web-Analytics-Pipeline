use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use kafka_client::{Consumer, ConsumerConfig, KafkaClientBuilder};
use redis_client::RedisClient;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::{interval, sleep};
use tracing::{error, info, warn};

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

#[derive(Default)]
struct AggregatedMetrics {
    request_count: HashMap<String, u64>,
    error_count: HashMap<String, u64>,
    response_times: HashMap<String, Vec<u64>>,
    unique_visitors: HashMap<String, std::collections::HashSet<String>>,
    path_counts: HashMap<String, u64>,
    status_code_counts: HashMap<u16, u64>,
    user_agent_counts: HashMap<String, u64>,
    referer_counts: HashMap<String, u64>,
}

struct AnalyticsProcessor {
    consumer: Arc<Consumer>,
    redis_client: Arc<RedisClient>,
    metrics_buffer: Arc<Mutex<AggregatedMetrics>>,
}

impl AnalyticsProcessor {
    async fn new(kafka_addr: String, redis_addr: SocketAddr, group_id: String) -> Result<Self> {
        info!("Connecting to Kafka at {}", kafka_addr);
        let consumer = KafkaClientBuilder::new()
            .broker(kafka_addr)
            .build_consumer_with_config(ConsumerConfig {
                group_id,
                enable_auto_commit: true,
                auto_commit_interval_ms: 5000,
                ..Default::default()
            });

        info!("Connecting to Redis at {}", redis_addr);
        let redis_client = RedisClient::connect(redis_addr)
            .await
            .context("Failed to connect to Redis")?;

        Ok(Self {
            consumer: Arc::new(consumer),
            redis_client: Arc::new(redis_client),
            metrics_buffer: Arc::new(Mutex::new(AggregatedMetrics::default())),
        })
    }

    async fn run(&self) -> Result<()> {
        // Subscribe to analytics topic
        self.consumer
            .subscribe(vec!["analytics".to_string()])
            .await
            .context("Failed to subscribe to analytics topic")?;

        info!("Successfully subscribed to analytics topic");

        // Start flush task
        let _flush_handle = self.spawn_flush_task();

        // Main processing loop
        loop {
            match self.consumer.poll(1000).await {
                Ok(messages) => {
                    if !messages.is_empty() {
                        info!("Received {} messages", messages.len());
                        for message in messages {
                            if let Err(e) = self.process_message(&message).await {
                                error!("Failed to process message: {}", e);
                            }
                        }
                    }
                }
                Err(e) => {
                    error!("Failed to poll messages: {}", e);
                    sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    async fn process_message(&self, message: &kafka_clone::Message) -> Result<()> {
        // Parse the message payload
        let event: AnalyticsEvent = serde_json::from_slice(&message.value)
            .context("Failed to deserialize analytics event")?;

        // Parse timestamp
        let timestamp = DateTime::parse_from_rfc3339(&event.timestamp)
            .context("Failed to parse timestamp")?
            .with_timezone(&Utc);

        // Generate time-based keys
        let minute_key = timestamp.format("%Y%m%d%H%M").to_string();
        let hour_key = timestamp.format("%Y%m%d%H").to_string();
        let day_key = timestamp.format("%Y%m%d").to_string();

        // Update aggregated metrics
        let mut metrics = self.metrics_buffer.lock().await;

        // Request counts by time
        *metrics.request_count.entry(format!("req:min:{}", minute_key)).or_insert(0) += 1;
        *metrics.request_count.entry(format!("req:hour:{}", hour_key)).or_insert(0) += 1;
        *metrics.request_count.entry(format!("req:day:{}", day_key)).or_insert(0) += 1;

        // Error counts (4xx and 5xx status codes)
        if event.status_code >= 400 {
            *metrics.error_count.entry(format!("err:min:{}", minute_key)).or_insert(0) += 1;
            *metrics.error_count.entry(format!("err:hour:{}", hour_key)).or_insert(0) += 1;
            *metrics.error_count.entry(format!("err:day:{}", day_key)).or_insert(0) += 1;
        }

        // Response times
        metrics.response_times
            .entry(format!("rt:min:{}", minute_key))
            .or_insert_with(Vec::new)
            .push(event.response_time_ms);

        // Unique visitors
        metrics.unique_visitors
            .entry(format!("uv:hour:{}", hour_key))
            .or_insert_with(std::collections::HashSet::new)
            .insert(event.client_ip.clone());

        metrics.unique_visitors
            .entry(format!("uv:day:{}", day_key))
            .or_insert_with(std::collections::HashSet::new)
            .insert(event.client_ip);

        // Path counts
        *metrics.path_counts.entry(event.path.clone()).or_insert(0) += 1;

        // Status code counts
        *metrics.status_code_counts.entry(event.status_code).or_insert(0) += 1;

        // User agent counts
        if let Some(ua) = event.user_agent {
            let parsed_ua = parse_user_agent(&ua);
            *metrics.user_agent_counts.entry(parsed_ua).or_insert(0) += 1;
        }

        // Referer counts
        if let Some(referer) = event.referer {
            if !referer.is_empty() && referer != "-" {
                *metrics.referer_counts.entry(referer).or_insert(0) += 1;
            }
        }

        Ok(())
    }

    fn spawn_flush_task(&self) -> tokio::task::JoinHandle<()> {
        let redis_client = Arc::clone(&self.redis_client);
        let metrics_buffer = Arc::clone(&self.metrics_buffer);

        tokio::spawn(async move {
            let mut flush_interval = interval(Duration::from_secs(10));
            
            loop {
                flush_interval.tick().await;
                
                let start = Instant::now();
                match flush_metrics_to_redis(&redis_client, &metrics_buffer).await {
                    Ok(count) => {
                        if count > 0 {
                            info!(
                                "Flushed {} metrics to Redis in {:?}",
                                count,
                                start.elapsed()
                            );
                        }
                    }
                    Err(e) => {
                        error!("Failed to flush metrics to Redis: {}", e);
                    }
                }
            }
        })
    }
}

async fn flush_metrics_to_redis(
    redis_client: &RedisClient,
    metrics_buffer: &Mutex<AggregatedMetrics>,
) -> Result<usize> {
    let mut metrics = metrics_buffer.lock().await;
    let mut operations = 0;

    // Flush request counts
    for (key, count) in metrics.request_count.drain() {
        redis_client.incr(&key).await
            .context("Failed to increment request count")?;
        
        // Also update the count directly if it's higher
        let current_key = format!("analytics:{}", key);
        redis_client.set(&current_key, count.to_string().as_bytes()).await
            .context("Failed to set request count")?;
        operations += 1;
    }

    // Flush error counts
    for (key, count) in metrics.error_count.drain() {
        let current_key = format!("analytics:{}", key);
        redis_client.set(&current_key, count.to_string().as_bytes()).await
            .context("Failed to set error count")?;
        operations += 1;
    }

    // Flush response times (calculate averages)
    for (key, times) in metrics.response_times.drain() {
        if !times.is_empty() {
            let avg = times.iter().sum::<u64>() / times.len() as u64;
            let min = *times.iter().min().unwrap();
            let max = *times.iter().max().unwrap();
            
            let stats_key = format!("analytics:{}", key);
            let stats_value = format!("{{\"avg\":{},\"min\":{},\"max\":{},\"count\":{}}}", 
                avg, min, max, times.len());
            
            redis_client.set(&stats_key, stats_value.as_bytes()).await
                .context("Failed to set response time stats")?;
            operations += 1;
        }
    }

    // Flush unique visitors
    for (key, visitors) in metrics.unique_visitors.drain() {
        let count_key = format!("analytics:{}", key);
        redis_client.set(&count_key, visitors.len().to_string().as_bytes()).await
            .context("Failed to set unique visitor count")?;
        operations += 1;
    }

    // Flush path counts
    for (path, _count) in metrics.path_counts.drain() {
        let key = format!("analytics:path:{}", path);
        redis_client.incr(&key).await
            .context("Failed to increment path count")?;
        operations += 1;
    }

    // Flush status code counts
    for (code, _count) in metrics.status_code_counts.drain() {
        let key = format!("analytics:status:{}", code);
        redis_client.incr(&key).await
            .context("Failed to increment status code count")?;
        operations += 1;
    }

    // Flush user agent counts
    for (ua, _count) in metrics.user_agent_counts.drain() {
        let key = format!("analytics:ua:{}", ua);
        redis_client.incr(&key).await
            .context("Failed to increment user agent count")?;
        operations += 1;
    }

    // Flush referer counts
    for (referer, _count) in metrics.referer_counts.drain() {
        let key = format!("analytics:referer:{}", referer);
        redis_client.incr(&key).await
            .context("Failed to increment referer count")?;
        operations += 1;
    }

    Ok(operations)
}

fn parse_user_agent(ua: &str) -> String {
    // Simple user agent parsing
    if ua.contains("Chrome") && !ua.contains("Edg") {
        "Chrome".to_string()
    } else if ua.contains("Firefox") {
        "Firefox".to_string()
    } else if ua.contains("Safari") && !ua.contains("Chrome") {
        "Safari".to_string()
    } else if ua.contains("Edg") {
        "Edge".to_string()
    } else if ua.contains("bot") || ua.contains("Bot") {
        "Bot".to_string()
    } else {
        "Other".to_string()
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("analytics_processor=info".parse()?)
        )
        .init();

    info!("Starting Analytics Processor");

    let kafka_addr = std::env::var("KAFKA_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:9092".to_string());
    
    let redis_addr = std::env::var("REDIS_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:6379".to_string())
        .parse::<SocketAddr>()
        .context("Invalid Redis address")?;

    let group_id = std::env::var("CONSUMER_GROUP_ID")
        .unwrap_or_else(|_| "analytics-processor-group".to_string());

    let processor = AnalyticsProcessor::new(kafka_addr, redis_addr, group_id).await?;

    info!("Analytics Processor initialized successfully");

    // Run with retry logic
    loop {
        match processor.run().await {
            Ok(_) => {
                warn!("Analytics processor stopped unexpectedly");
            }
            Err(e) => {
                error!("Analytics processor error: {}", e);
            }
        }
        
        warn!("Restarting analytics processor in 5 seconds...");
        sleep(Duration::from_secs(5)).await;
    }
}