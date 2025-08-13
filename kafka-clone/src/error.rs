use thiserror::Error;

#[derive(Error, Debug)]
pub enum KafkaError {
    #[error("Topic not found: {0}")]
    TopicNotFound(String),
    
    #[error("Partition not found: topic={0}, partition={1}")]
    PartitionNotFound(String, u32),
    
    #[error("Invalid offset: {0}")]
    InvalidOffset(u64),
    
    #[error("Consumer group not found: {0}")]
    ConsumerGroupNotFound(String),
    
    #[error("Producer error: {0}")]
    ProducerError(String),
    
    #[error("Consumer error: {0}")]
    ConsumerError(String),
    
    #[error("Protocol error: {0}")]
    ProtocolError(String),
    
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),
    
    #[error("Serialization error: {0}")]
    SerializationError(#[from] bincode::Error),
    
    #[error("JSON error: {0}")]
    JsonError(#[from] serde_json::Error),
    
    #[error("Internal error: {0}")]
    InternalError(String),
}

pub type Result<T> = std::result::Result<T, KafkaError>;