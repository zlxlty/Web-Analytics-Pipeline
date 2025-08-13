use crate::{error::Result, message::Message, KafkaError};
use parking_lot::RwLock;
use std::sync::Arc;

#[derive(Debug)]
pub struct Partition {
    pub id: u32,
    pub topic: String,
    messages: Arc<RwLock<Vec<Message>>>,
    next_offset: Arc<RwLock<u64>>,
}

impl Partition {
    pub fn new(id: u32, topic: String) -> Self {
        Self {
            id,
            topic,
            messages: Arc::new(RwLock::new(Vec::new())),
            next_offset: Arc::new(RwLock::new(0)),
        }
    }
    
    pub fn append(&self, mut message: Message) -> Result<u64> {
        let mut messages = self.messages.write();
        let mut next_offset = self.next_offset.write();
        
        let offset = *next_offset;
        message.offset = Some(offset);
        message.partition = Some(self.id);
        
        messages.push(message);
        *next_offset += 1;
        
        Ok(offset)
    }
    
    pub fn read(&self, start_offset: u64, max_messages: usize) -> Result<Vec<Message>> {
        let messages = self.messages.read();
        
        if start_offset as usize >= messages.len() {
            return Ok(Vec::new());
        }
        
        let start = start_offset as usize;
        let end = std::cmp::min(start + max_messages, messages.len());
        
        Ok(messages[start..end].to_vec())
    }
    
    pub fn get_latest_offset(&self) -> u64 {
        *self.next_offset.read()
    }
    
    pub fn get_message_count(&self) -> usize {
        self.messages.read().len()
    }
    
    pub fn get_messages_from(&self, offset: u64) -> Result<Vec<Message>> {
        let messages = self.messages.read();
        
        if offset as usize > messages.len() {
            return Err(KafkaError::InvalidOffset(offset));
        }
        
        Ok(messages[offset as usize..].to_vec())
    }
    
    pub fn truncate(&self, offset: u64) -> Result<()> {
        let mut messages = self.messages.write();
        
        if offset as usize > messages.len() {
            return Err(KafkaError::InvalidOffset(offset));
        }
        
        messages.truncate(offset as usize);
        
        let mut next_offset = self.next_offset.write();
        *next_offset = offset;
        
        Ok(())
    }
}

#[cfg(test)]
#[path = "partition_test.rs"]
mod partition_test;