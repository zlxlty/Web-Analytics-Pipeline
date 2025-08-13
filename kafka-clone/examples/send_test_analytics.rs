use kafka_client::KafkaClientBuilder;
use serde_json::json;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Sending test analytics event...");
    
    let producer = KafkaClientBuilder::new()
        .broker("127.0.0.1:9092")
        .build_producer();
    
    // Create a test analytics event
    let test_event = json!({
        "event_id": "test-12345",
        "timestamp": "2025-01-01T12:00:00Z",
        "method": "GET",
        "path": "/api/test",
        "status_code": 200,
        "response_time_ms": 25,
        "client_ip": "127.0.0.1:54321",
        "user_agent": "TestClient/1.0",
        "referer": null,
        "content_length": null,
        "upstream_addr": "127.0.0.1:8080"
    });
    
    let event_json = serde_json::to_vec(&test_event)?;
    
    println!("Event JSON: {}", serde_json::to_string_pretty(&test_event)?);
    println!("\nSending to analytics-events topic...");
    
    match producer.send("analytics-events".to_string(), None, event_json).await {
        Ok(_) => println!("✓ Event sent successfully"),
        Err(e) => println!("✗ Failed to send event: {}", e),
    }
    
    // Flush to ensure it's sent
    producer.flush().await?;
    println!("✓ Producer flushed");
    
    println!("\nNow run 'cargo run --example consume_analytics' to see the event");
    
    Ok(())
}