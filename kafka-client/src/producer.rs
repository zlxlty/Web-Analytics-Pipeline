use crate::connection::ConnectionPool;
use kafka_clone::{
    error::Result,
    message::Message,
    protocol::{Request, Response},
};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{interval, Duration};
use tracing::{debug, error};

#[derive(Debug, Clone)]
pub struct ProducerConfig {
    pub batch_size: usize,
    pub linger_ms: u64,
    pub compression: Option<String>,
    pub acks: i32,
    pub retries: u32,
}

impl Default for ProducerConfig {
    fn default() -> Self {
        Self {
            batch_size: 16384,
            linger_ms: 100,
            compression: None,
            acks: 1,
            retries: 3,
        }
    }
}

pub struct Producer {
    pool: Arc<ConnectionPool>,
    config: ProducerConfig,
    batch: Arc<Mutex<ProducerBatch>>,
}

struct ProducerBatch {
    messages: Vec<PendingMessage>,
    size: usize,
}

struct PendingMessage {
    topic: String,
    key: Option<Vec<u8>>,
    value: Vec<u8>,
}

impl Producer {
    pub fn new(broker_addr: String, config: ProducerConfig) -> Self {
        let producer = Self {
            pool: Arc::new(ConnectionPool::new(broker_addr)),
            config: config.clone(),
            batch: Arc::new(Mutex::new(ProducerBatch {
                messages: Vec::new(),
                size: 0,
            })),
        };
        
        // Start background task to flush batches periodically
        if config.linger_ms > 0 {
            let batch = producer.batch.clone();
            let pool = producer.pool.clone();
            let linger_ms = config.linger_ms;
            
            tokio::spawn(async move {
                let mut interval = interval(Duration::from_millis(linger_ms));
                loop {
                    interval.tick().await;
                    Self::flush_batch(&batch, &pool).await;
                }
            });
        }
        
        producer
    }
    
    pub async fn send(&self, topic: String, key: Option<Vec<u8>>, value: Vec<u8>) -> Result<()> {
        let msg_size = value.len() + key.as_ref().map(|k| k.len()).unwrap_or(0);
        
        let mut batch = self.batch.lock().await;
        
        // Check if adding this message would exceed batch size
        if batch.size + msg_size > self.config.batch_size && !batch.messages.is_empty() {
            // Flush current batch
            drop(batch);
            Self::flush_batch(&self.batch, &self.pool).await;
            batch = self.batch.lock().await;
        }
        
        batch.messages.push(PendingMessage { topic, key, value });
        batch.size += msg_size;
        
        // If batch is now full, flush it
        if batch.size >= self.config.batch_size {
            drop(batch);
            Self::flush_batch(&self.batch, &self.pool).await;
        }
        
        Ok(())
    }
    
    pub async fn send_message(&self, topic: String, message: Message) -> Result<()> {
        self.send(topic, message.key, message.value).await
    }
    
    pub async fn flush(&self) -> Result<()> {
        Self::flush_batch(&self.batch, &self.pool).await;
        Ok(())
    }
    
    async fn flush_batch(batch: &Arc<Mutex<ProducerBatch>>, pool: &Arc<ConnectionPool>) {
        let mut batch = batch.lock().await;
        if batch.messages.is_empty() {
            return;
        }
        
        // Group messages by topic
        let mut topic_messages: std::collections::HashMap<String, Vec<(Option<Vec<u8>>, Vec<u8>)>> = 
            std::collections::HashMap::new();
            
        for msg in batch.messages.drain(..) {
            topic_messages
                .entry(msg.topic)
                .or_insert_with(Vec::new)
                .push((msg.key, msg.value));
        }
        batch.size = 0;
        drop(batch);
        
        // Send each topic's messages
        for (topic, messages) in topic_messages {
            let request = Request::Produce {
                topic: topic.clone(),
                messages,
                partition_key: None,
            };
            
            match pool.send_request(request).await {
                Ok(Response::ProduceResult { partition, base_offset, message_count }) => {
                    debug!(
                        "Produced {} messages to topic {} partition {} starting at offset {}",
                        message_count, topic, partition, base_offset
                    );
                }
                Ok(Response::Error(e)) => {
                    error!("Failed to produce to topic {}: {}", topic, e);
                }
                Ok(_) => {
                    error!("Unexpected response for produce request");
                }
                Err(e) => {
                    error!("Failed to send produce request: {}", e);
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct AsyncProducer {
    inner: Arc<Producer>,
}

impl AsyncProducer {
    pub fn new(broker_addr: String, config: ProducerConfig) -> Self {
        Self {
            inner: Arc::new(Producer::new(broker_addr, config)),
        }
    }
    
    pub async fn send(&self, topic: String, key: Option<Vec<u8>>, value: Vec<u8>) -> Result<()> {
        self.inner.send(topic, key, value).await
    }
    
    pub async fn send_message(&self, topic: String, message: Message) -> Result<()> {
        self.inner.send_message(topic, message).await
    }
    
    pub async fn flush(&self) -> Result<()> {
        self.inner.flush().await
    }
}