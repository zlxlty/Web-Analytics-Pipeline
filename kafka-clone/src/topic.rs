use crate::{error::Result, message::Message, partition::Partition, KafkaError};
use dashmap::DashMap;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct TopicConfig {
    pub name: String,
    pub partitions: u32,
    pub replication_factor: u32,
    pub retention_ms: Option<u64>,
    pub segment_size: u64,
}

impl Default for TopicConfig {
    fn default() -> Self {
        Self {
            name: String::new(),
            partitions: 3,
            replication_factor: 1,
            retention_ms: Some(7 * 24 * 60 * 60 * 1000), // 7 days
            segment_size: 1024 * 1024 * 1024, // 1GB
        }
    }
}

#[derive(Debug)]
pub struct Topic {
    pub config: TopicConfig,
    partitions: Arc<DashMap<u32, Arc<Partition>>>,
}

impl Topic {
    pub fn new(config: TopicConfig) -> Self {
        let partitions = Arc::new(DashMap::new());
        
        // Create partitions
        for i in 0..config.partitions {
            let partition = Arc::new(Partition::new(i, config.name.clone()));
            partitions.insert(i, partition);
        }
        
        Self {
            config,
            partitions,
        }
    }
    
    pub fn get_partition(&self, partition_id: u32) -> Result<Arc<Partition>> {
        self.partitions
            .get(&partition_id)
            .map(|p| p.value().clone())
            .ok_or_else(|| KafkaError::PartitionNotFound(self.config.name.clone(), partition_id))
    }
    
    pub fn append(&self, partition_id: u32, message: Message) -> Result<u64> {
        let partition = self.get_partition(partition_id)?;
        partition.append(message)
    }
    
    pub fn append_to_partition(&self, message: Message, partition_key: Option<&[u8]>) -> Result<(u32, u64)> {
        let partition_id = if let Some(key) = partition_key {
            // Simple hash-based partitioning
            let hash = key.iter().fold(0u32, |acc, &b| acc.wrapping_add(b as u32));
            hash % self.config.partitions
        } else {
            // Round-robin for messages without keys
            use std::sync::atomic::{AtomicU32, Ordering};
            static COUNTER: AtomicU32 = AtomicU32::new(0);
            COUNTER.fetch_add(1, Ordering::Relaxed) % self.config.partitions
        };
        
        let offset = self.append(partition_id, message)?;
        Ok((partition_id, offset))
    }
    
    pub fn read(&self, partition_id: u32, start_offset: u64, max_messages: usize) -> Result<Vec<Message>> {
        let partition = self.get_partition(partition_id)?;
        partition.read(start_offset, max_messages)
    }
    
    pub fn get_partition_count(&self) -> u32 {
        self.config.partitions
    }
    
    pub fn get_latest_offset(&self, partition_id: u32) -> Result<u64> {
        let partition = self.get_partition(partition_id)?;
        Ok(partition.get_latest_offset())
    }
    
    pub fn get_all_partitions(&self) -> Vec<u32> {
        (0..self.config.partitions).collect()
    }
}

#[cfg(test)]
#[path = "topic_test.rs"]
mod topic_test;