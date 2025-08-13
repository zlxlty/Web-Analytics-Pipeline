use kafka_client::{AdminClient, KafkaClientBuilder};
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Note: Make sure the Kafka broker is running on localhost:9092
    // Run with: cargo run --bin kafka-clone
    
    let broker_addr = "127.0.0.1:9092";
    
    // Create admin client
    let admin = AdminClient::new(broker_addr.to_string());
    
    // Create a topic
    println!("Creating topic 'events' with 3 partitions...");
    admin.create_topic("events".to_string(), 3, 1).await?;
    
    // List topics
    let topics = admin.list_topics().await?;
    println!("Available topics: {:?}", topics);
    
    // Create a producer
    let producer = KafkaClientBuilder::new()
        .broker(broker_addr)
        .build_producer();
    
    // Send some messages
    println!("\nSending messages...");
    for i in 0..10 {
        let key = format!("user-{}", i % 3).into_bytes();
        let value = format!("Event {} from user {}", i, i % 3).into_bytes();
        producer.send("events".to_string(), Some(key), value).await?;
        println!("Sent message {}", i);
    }
    
    // Flush to ensure all messages are sent
    producer.flush().await?;
    println!("All messages sent!");
    
    // Create a consumer
    let consumer = KafkaClientBuilder::new()
        .broker(broker_addr)
        .build_consumer("demo-group".to_string());
    
    // Subscribe to the topic
    println!("\nSubscribing to 'events' topic...");
    consumer.subscribe(vec!["events".to_string()]).await?;
    
    // Wait a bit for partition assignment
    sleep(Duration::from_millis(100)).await;
    
    // Poll for messages
    println!("\nPolling for messages...");
    let messages = consumer.poll(1000).await?;
    
    println!("Received {} messages:", messages.len());
    for msg in &messages {
        let key = msg.key.as_ref()
            .map(|k| String::from_utf8_lossy(k).to_string())
            .unwrap_or_else(|| "null".to_string());
        let value = String::from_utf8_lossy(&msg.value);
        println!("  Key: {}, Value: {}, Offset: {:?}", key, value, msg.offset);
    }
    
    // Commit offsets
    println!("\nCommitting offsets...");
    consumer.commit().await?;
    
    // Poll again - should get no messages since we committed
    println!("\nPolling again after commit...");
    let messages = consumer.poll(100).await?;
    println!("Received {} messages (should be 0)", messages.len());
    
    // Clean up
    consumer.close().await?;
    admin.delete_topic("events".to_string()).await?;
    println!("\nCleaned up topic");
    
    Ok(())
}