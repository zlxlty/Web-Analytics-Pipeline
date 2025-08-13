pub mod connection;
pub mod consumer;
pub mod producer;

use crate::connection::ConnectionPool;
use kafka_clone::{
    error::{KafkaError, Result},
    protocol::{Request, Response},
};
use std::sync::Arc;

pub use consumer::{Consumer, ConsumerConfig};
pub use producer::{Producer, ProducerConfig};

#[derive(Clone)]
pub struct KafkaClientBuilder {
    broker_addrs: Vec<String>,
}

impl KafkaClientBuilder {
    pub fn new() -> Self {
        Self {
            broker_addrs: vec!["127.0.0.1:9092".to_string()],
        }
    }
    
    pub fn broker(mut self, addr: impl Into<String>) -> Self {
        self.broker_addrs = vec![addr.into()];
        self
    }
    
    pub fn brokers(mut self, addrs: Vec<String>) -> Self {
        self.broker_addrs = addrs;
        self
    }
    
    pub fn build_producer(self) -> Producer {
        Producer::new(self.broker_addrs[0].clone(), ProducerConfig::default())
    }
    
    pub fn build_producer_with_config(self, config: ProducerConfig) -> Producer {
        Producer::new(self.broker_addrs[0].clone(), config)
    }
    
    pub fn build_consumer(self, group_id: String) -> Consumer {
        let config = ConsumerConfig {
            group_id,
            ..Default::default()
        };
        Consumer::new(self.broker_addrs[0].clone(), config)
    }
    
    pub fn build_consumer_with_config(self, config: ConsumerConfig) -> Consumer {
        Consumer::new(self.broker_addrs[0].clone(), config)
    }
}

pub struct AdminClient {
    pool: Arc<ConnectionPool>,
}

impl AdminClient {
    pub fn new(broker_addr: String) -> Self {
        Self {
            pool: Arc::new(ConnectionPool::new(broker_addr)),
        }
    }
    
    pub async fn create_topic(&self, name: String, partitions: u32, replication_factor: u32) -> Result<()> {
        let request = Request::CreateTopic {
            name,
            partitions,
            replication_factor,
        };
        
        match self.pool.send_request(request).await? {
            Response::TopicCreated => Ok(()),
            Response::Error(e) => Err(KafkaError::InternalError(e)),
            _ => Err(KafkaError::ProtocolError("Unexpected response".to_string())),
        }
    }
    
    pub async fn delete_topic(&self, name: String) -> Result<()> {
        let request = Request::DeleteTopic { name };
        
        match self.pool.send_request(request).await? {
            Response::TopicDeleted => Ok(()),
            Response::Error(e) => Err(KafkaError::InternalError(e)),
            _ => Err(KafkaError::ProtocolError("Unexpected response".to_string())),
        }
    }
    
    pub async fn list_topics(&self) -> Result<Vec<String>> {
        let request = Request::ListTopics;
        
        match self.pool.send_request(request).await? {
            Response::Topics(topics) => Ok(topics),
            Response::Error(e) => Err(KafkaError::InternalError(e)),
            _ => Err(KafkaError::ProtocolError("Unexpected response".to_string())),
        }
    }
    
    pub async fn list_partitions(&self, topic: String) -> Result<Vec<u32>> {
        let request = Request::ListPartitions { topic };
        
        match self.pool.send_request(request).await? {
            Response::Partitions(partitions) => Ok(partitions),
            Response::Error(e) => Err(KafkaError::InternalError(e)),
            _ => Err(KafkaError::ProtocolError("Unexpected response".to_string())),
        }
    }
}