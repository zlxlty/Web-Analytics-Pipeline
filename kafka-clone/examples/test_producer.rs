use kafka_client::{AdminClient, KafkaClientBuilder};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Testing Kafka producer...");
    
    // Create admin and topic
    let admin = AdminClient::new("127.0.0.1:9092".to_string());
    let _ = admin.create_topic("producer-test".to_string(), 1, 1).await;
    
    // Create producer
    println!("Creating producer...");
    let producer = KafkaClientBuilder::new()
        .broker("127.0.0.1:9092")
        .build_producer();
    
    // Send a message
    println!("Sending message...");
    match producer.send(
        "producer-test".to_string(), 
        Some(b"key1".to_vec()), 
        b"Hello, Kafka!".to_vec()
    ).await {
        Ok(_) => println!("Message sent successfully"),
        Err(e) => println!("Error sending message: {}", e),
    }
    
    // Flush
    println!("Flushing producer...");
    match producer.flush().await {
        Ok(_) => println!("Producer flushed successfully"),
        Err(e) => println!("Error flushing producer: {}", e),
    }
    
    println!("Producer test completed!");
    Ok(())
}