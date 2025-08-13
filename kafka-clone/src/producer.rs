use crate::{
    error::Result,
    message::Message,
    protocol::{KafkaClient, Request, Response},
};
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Debug, Clone)]
pub struct ProducerConfig {
    pub batch_size: usize,
    pub linger_ms: u64,
    pub compression: Option<String>,
    pub acks: i32, // 0: no ack, 1: leader ack, -1: all replicas ack
}

impl Default for ProducerConfig {
    fn default() -> Self {
        Self {
            batch_size: 16384,
            linger_ms: 100,
            compression: None,
            acks: 1,
        }
    }
}

pub struct Producer {
    client: Arc<KafkaClient>,
    _config: ProducerConfig,
    buffer: Arc<Mutex<Vec<(String, Option<Vec<u8>>, Vec<u8>)>>>,
}

impl Producer {
    pub fn new(broker_addr: String, config: ProducerConfig) -> Self {
        Self {
            client: Arc::new(KafkaClient::new(broker_addr)),
            _config: config,
            buffer: Arc::new(Mutex::new(Vec::new())),
        }
    }
    
    pub async fn send(&self, topic: String, key: Option<Vec<u8>>, value: Vec<u8>) -> Result<()> {
        // For now, send immediately. In a real implementation, we'd batch messages
        let request = Request::Produce {
            topic,
            messages: vec![(key.clone(), value)],
            partition_key: key,
        };
        
        match self.client.send_request(request).await? {
            Response::ProduceResult { .. } => Ok(()),
            Response::Error(e) => Err(crate::KafkaError::ProducerError(e)),
            _ => Err(crate::KafkaError::ProtocolError("Unexpected response".to_string())),
        }
    }
    
    pub async fn send_batch(&self, topic: String, messages: Vec<(Option<Vec<u8>>, Vec<u8>)>) -> Result<()> {
        if messages.is_empty() {
            return Ok(());
        }
        
        let request = Request::Produce {
            topic,
            messages,
            partition_key: None,
        };
        
        match self.client.send_request(request).await? {
            Response::ProduceResult { .. } => Ok(()),
            Response::Error(e) => Err(crate::KafkaError::ProducerError(e)),
            _ => Err(crate::KafkaError::ProtocolError("Unexpected response".to_string())),
        }
    }
    
    pub async fn flush(&self) -> Result<()> {
        // Flush any buffered messages
        let mut buffer = self.buffer.lock().await;
        if buffer.is_empty() {
            return Ok(());
        }
        
        // Group messages by topic
        let mut topic_messages: std::collections::HashMap<String, Vec<(Option<Vec<u8>>, Vec<u8>)>> = 
            std::collections::HashMap::new();
            
        for (topic, key, value) in buffer.drain(..) {
            topic_messages.entry(topic).or_insert_with(Vec::new).push((key, value));
        }
        
        // Send each topic's messages
        for (topic, messages) in topic_messages {
            self.send_batch(topic, messages).await?;
        }
        
        Ok(())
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
        self.inner.send(topic, message.key, message.value).await
    }
    
    pub async fn flush(&self) -> Result<()> {
        self.inner.flush().await
    }
}