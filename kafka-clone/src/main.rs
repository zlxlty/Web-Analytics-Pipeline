use kafka_clone::{broker::BrokerConfig, KafkaBroker};
use tracing::{info, Level};
use tracing_subscriber::FmtSubscriber;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;
    
    // Create broker config
    let config = BrokerConfig {
        host: std::env::var("KAFKA_HOST").unwrap_or_else(|_| "127.0.0.1".to_string()),
        port: std::env::var("KAFKA_PORT")
            .unwrap_or_else(|_| "9092".to_string())
            .parse()?,
        ..Default::default()
    };
    
    info!("Starting Kafka broker on {}:{}", config.host, config.port);
    
    // Create and start broker
    let broker = KafkaBroker::new(config);
    broker.start().await?;
    
    Ok(())
}
