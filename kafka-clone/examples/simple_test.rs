use kafka_client::AdminClient;
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Testing Kafka clone connection...");

    let admin = AdminClient::new("127.0.0.1:9092".to_string());

    // Try to list topics
    println!("Listing topics...");
    match admin.list_topics().await {
        Ok(topics) => println!("Topics: {:?}", topics),
        Err(e) => println!("Error listing topics: {}", e),
    }

    // Try to create a topic
    println!("\nCreating test topic...");
    match admin.create_topic("test".to_string(), 1, 1).await {
        Ok(_) => println!("Topic created successfully"),
        Err(e) => println!("Error creating topic: {}", e),
    }

    // List topics again
    println!("\nListing topics again...");
    match admin.list_topics().await {
        Ok(topics) => println!("Topics: {:?}", topics),
        Err(e) => println!("Error listing topics: {}", e),
    }

    Ok(())
}
