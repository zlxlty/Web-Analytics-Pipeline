use kafka_client::{AdminClient, KafkaClientBuilder};
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Testing Kafka consumer...");
    
    // Create admin and topic
    let admin = AdminClient::new("127.0.0.1:9092".to_string());
    let _ = admin.create_topic("consumer-test".to_string(), 2, 1).await;
    
    // First produce some messages
    println!("Producing test messages...");
    let producer = KafkaClientBuilder::new()
        .broker("127.0.0.1:9092")
        .build_producer();
    
    for i in 0..5 {
        producer.send(
            "consumer-test".to_string(),
            None,
            format!("Message {}", i).into_bytes()
        ).await?;
    }
    producer.flush().await?;
    println!("Produced 5 messages");
    
    // Create consumer
    println!("\nCreating consumer...");
    let consumer = KafkaClientBuilder::new()
        .broker("127.0.0.1:9092")
        .build_consumer("test-consumer-group".to_string());
    
    // Subscribe to topic
    println!("Subscribing to topic...");
    match consumer.subscribe(vec!["consumer-test".to_string()]).await {
        Ok(_) => println!("Subscribed successfully"),
        Err(e) => {
            println!("Error subscribing: {}", e);
            return Err(e.into());
        }
    }
    
    // Wait a bit for partition assignment
    println!("Waiting for partition assignment...");
    sleep(Duration::from_millis(500)).await;
    
    // Poll for messages
    println!("Polling for messages...");
    match consumer.poll(1000).await {
        Ok(messages) => {
            println!("Received {} messages:", messages.len());
            for msg in messages {
                println!("  - {}", String::from_utf8_lossy(&msg.value));
            }
        }
        Err(e) => println!("Error polling: {}", e),
    }
    
    // Close consumer
    println!("\nClosing consumer...");
    consumer.close().await?;
    
    println!("Consumer test completed!");
    Ok(())
}