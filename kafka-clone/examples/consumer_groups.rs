use kafka_client::{AdminClient, KafkaClientBuilder};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let broker_addr = "127.0.0.1:9092";
    
    // Create admin client and topic
    let admin = AdminClient::new(broker_addr.to_string());
    admin.create_topic("user-events".to_string(), 4, 1).await?;
    
    // Create producer
    let producer = KafkaClientBuilder::new()
        .broker(broker_addr)
        .build_producer();
    
    // Send 100 messages across different users
    println!("Producing 100 messages...");
    for i in 0..100 {
        let user_id = i % 10;
        let key = format!("user-{}", user_id).into_bytes();
        let value = format!("Event {} for user {}", i, user_id).into_bytes();
        producer.send("user-events".to_string(), Some(key), value).await?;
    }
    producer.flush().await?;
    println!("Messages produced!");
    
    // Create shared message counter
    let total_consumed = Arc::new(Mutex::new(0));
    
    // Spawn 3 consumers in the same group
    let mut handles = vec![];
    
    for consumer_id in 0..3 {
        let broker_addr = broker_addr.to_string();
        let total_consumed = total_consumed.clone();
        
        let handle = tokio::spawn(async move {
            let consumer = KafkaClientBuilder::new()
                .broker(&broker_addr)
                .build_consumer("processing-group".to_string());
            
            consumer.subscribe(vec!["user-events".to_string()]).await.unwrap();
            sleep(Duration::from_millis(200)).await; // Wait for rebalance
            
            let mut consumed = 0;
            
            // Poll for messages
            for _ in 0..5 {
                let messages = consumer.poll(500).await.unwrap();
                consumed += messages.len();
                
                if !messages.is_empty() {
                    println!("Consumer {} received {} messages", consumer_id, messages.len());
                }
                
                sleep(Duration::from_millis(100)).await;
            }
            
            consumer.commit().await.unwrap();
            consumer.close().await.unwrap();
            
            let mut total = total_consumed.lock().await;
            *total += consumed;
            
            println!("Consumer {} processed {} messages total", consumer_id, consumed);
        });
        
        handles.push(handle);
    }
    
    // Wait for all consumers to finish
    for handle in handles {
        handle.await?;
    }
    
    let total = total_consumed.lock().await;
    println!("\nTotal messages consumed by all consumers: {}", *total);
    println!("This demonstrates that messages are distributed among consumers in a group");
    
    // Create a new consumer in a different group
    println!("\nStarting a consumer in a different group...");
    let consumer = KafkaClientBuilder::new()
        .broker(broker_addr)
        .build_consumer("analytics-group".to_string());
    
    consumer.subscribe(vec!["user-events".to_string()]).await?;
    sleep(Duration::from_millis(100)).await;
    
    let messages = consumer.poll(1000).await?;
    println!("New group consumer received {} messages", messages.len());
    println!("This shows that different groups get their own copy of messages");
    
    consumer.close().await?;
    
    // Cleanup
    admin.delete_topic("user-events".to_string()).await?;
    
    Ok(())
}