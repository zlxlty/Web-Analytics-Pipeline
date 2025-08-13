use kafka_client::AdminClient;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Creating analytics-events topic...");
    
    let admin = AdminClient::new("127.0.0.1:9092".to_string());
    
    match admin.create_topic("analytics-events".to_string(), 3, 1).await {
        Ok(_) => println!("✓ Topic 'analytics-events' created successfully"),
        Err(e) => {
            if e.to_string().contains("already exists") {
                println!("✓ Topic 'analytics-events' already exists");
            } else {
                println!("✗ Error creating topic: {}", e);
                return Err(e.into());
            }
        }
    }
    
    // List all topics
    println!("\nListing all topics:");
    match admin.list_topics().await {
        Ok(topics) => {
            for topic in topics {
                println!("  - {}", topic);
            }
        }
        Err(e) => println!("Error listing topics: {}", e),
    }
    
    Ok(())
}