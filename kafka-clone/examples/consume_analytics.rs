use kafka_client::KafkaClientBuilder;
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Starting analytics event consumer...");
    
    // Create consumer
    let consumer = KafkaClientBuilder::new()
        .broker("127.0.0.1:9092")
        .build_consumer("analytics-viewer".to_string());
    
    // Subscribe to analytics-events topic
    println!("Subscribing to analytics-events topic...");
    match consumer.subscribe(vec!["analytics-events".to_string()]).await {
        Ok(_) => println!("✓ Subscribed successfully"),
        Err(e) => {
            println!("✗ Failed to subscribe: {}", e);
            return Err(e.into());
        }
    }
    
    // Wait for partition assignment
    sleep(Duration::from_millis(500)).await;
    
    println!("\nListening for analytics events (press Ctrl+C to stop)...\n");
    
    // Poll for messages
    loop {
        match consumer.poll(1000).await {
            Ok(messages) => {
                for msg in &messages {
                    // Parse and display the analytics event
                    if let Ok(event_json) = String::from_utf8(msg.value.clone()) {
                        if let Ok(event) = serde_json::from_str::<serde_json::Value>(&event_json) {
                            println!("📊 Analytics Event:");
                            println!("   Event ID: {}", event["event_id"]);
                            println!("   Time: {}", event["timestamp"]);
                            println!("   Method: {} {}", event["method"], event["path"]);
                            println!("   Status: {}", event["status_code"]);
                            println!("   Response Time: {}ms", event["response_time_ms"]);
                            println!("   Client: {}", event["client_ip"]);
                            if let Some(ua) = event["user_agent"].as_str() {
                                println!("   User Agent: {}", ua);
                            }
                            println!("   ---");
                        }
                    }
                }
                
                if !messages.is_empty() {
                    consumer.commit().await?;
                }
            }
            Err(e) => {
                println!("Error polling messages: {}", e);
                sleep(Duration::from_secs(1)).await;
            }
        }
        
        sleep(Duration::from_millis(100)).await;
    }
}