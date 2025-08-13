use serde::{Deserialize, Serialize};
use uuid::Uuid;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub id: Uuid,
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub timestamp: u64,
    pub headers: Vec<(String, Vec<u8>)>,
    pub offset: Option<u64>,
    pub partition: Option<u32>,
}

impl Message {
    pub fn new(key: Option<Vec<u8>>, value: Vec<u8>) -> Self {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
            
        Self {
            id: Uuid::new_v4(),
            key,
            value,
            timestamp,
            headers: Vec::new(),
            offset: None,
            partition: None,
        }
    }
    
    pub fn with_headers(mut self, headers: Vec<(String, Vec<u8>)>) -> Self {
        self.headers = headers;
        self
    }
    
    pub fn size(&self) -> usize {
        let mut size = 16; // UUID size
        size += 8; // timestamp
        
        if let Some(key) = &self.key {
            size += 4 + key.len(); // length prefix + data
        } else {
            size += 4; // just length prefix
        }
        
        size += 4 + self.value.len(); // length prefix + data
        
        // Headers
        size += 4; // header count
        for (k, v) in &self.headers {
            size += 4 + k.len() + 4 + v.len();
        }
        
        size += 8 + 4; // offset + partition
        
        size
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageBatch {
    pub messages: Vec<Message>,
    pub topic: String,
    pub partition: u32,
}

impl MessageBatch {
    pub fn new(topic: String, partition: u32) -> Self {
        Self {
            messages: Vec::new(),
            topic,
            partition,
        }
    }
    
    pub fn add(&mut self, message: Message) {
        self.messages.push(message);
    }
    
    pub fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }
    
    pub fn len(&self) -> usize {
        self.messages.len()
    }
}