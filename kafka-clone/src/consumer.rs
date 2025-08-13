use crate::{error::Result, KafkaError};
use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
pub struct ConsumerOffset {
    pub topic: String,
    pub partition: u32,
    pub offset: u64,
}

#[derive(Debug)]
pub struct ConsumerGroup {
    pub id: String,
    pub members: Arc<RwLock<Vec<String>>>,
    pub generation_id: Arc<RwLock<u32>>,
    pub leader_id: Arc<RwLock<Option<String>>>,
    pub offsets: Arc<DashMap<(String, u32), u64>>, // (topic, partition) -> offset
}

impl ConsumerGroup {
    pub fn new(id: String) -> Self {
        Self {
            id,
            members: Arc::new(RwLock::new(Vec::new())),
            generation_id: Arc::new(RwLock::new(0)),
            leader_id: Arc::new(RwLock::new(None)),
            offsets: Arc::new(DashMap::new()),
        }
    }
    
    pub async fn add_member(&self, member_id: String) -> Result<(u32, String, Vec<String>)> {
        let mut members = self.members.write().await;
        
        if !members.contains(&member_id) {
            members.push(member_id.clone());
        }
        
        // Increment generation when membership changes
        let mut generation = self.generation_id.write().await;
        *generation += 1;
        
        // Elect leader (first member)
        let mut leader = self.leader_id.write().await;
        if leader.is_none() || !members.contains(leader.as_ref().unwrap()) {
            *leader = members.first().cloned();
        }
        
        Ok((*generation, leader.clone().unwrap(), members.clone()))
    }
    
    pub async fn remove_member(&self, member_id: &str) -> Result<()> {
        let mut members = self.members.write().await;
        members.retain(|m| m != member_id);
        
        // Increment generation when membership changes
        let mut generation = self.generation_id.write().await;
        *generation += 1;
        
        // Re-elect leader if necessary
        let mut leader = self.leader_id.write().await;
        if leader.as_ref() == Some(&member_id.to_string()) {
            *leader = members.first().cloned();
        }
        
        Ok(())
    }
    
    pub fn commit_offset(&self, topic: String, partition: u32, offset: u64) {
        self.offsets.insert((topic, partition), offset);
    }
    
    pub fn get_offset(&self, topic: &str, partition: u32) -> Option<u64> {
        self.offsets
            .get(&(topic.to_string(), partition))
            .map(|entry| *entry.value())
    }
    
    pub async fn get_members(&self) -> Vec<String> {
        self.members.read().await.clone()
    }
}

#[derive(Debug)]
pub struct ConsumerGroupManager {
    groups: Arc<DashMap<String, Arc<ConsumerGroup>>>,
}

impl ConsumerGroupManager {
    pub fn new() -> Self {
        Self {
            groups: Arc::new(DashMap::new()),
        }
    }
    
    pub fn get_or_create_group(&self, group_id: String) -> Arc<ConsumerGroup> {
        self.groups
            .entry(group_id.clone())
            .or_insert_with(|| Arc::new(ConsumerGroup::new(group_id)))
            .value()
            .clone()
    }
    
    pub fn get_group(&self, group_id: &str) -> Option<Arc<ConsumerGroup>> {
        self.groups.get(group_id).map(|g| g.value().clone())
    }
    
    pub async fn join_group(&self, group_id: String, member_id: String) -> Result<(u32, String, String, Vec<String>)> {
        let group = self.get_or_create_group(group_id);
        let (generation, leader, members) = group.add_member(member_id.clone()).await?;
        Ok((generation, member_id, leader, members))
    }
    
    pub async fn leave_group(&self, group_id: &str, member_id: &str) -> Result<()> {
        if let Some(group) = self.get_group(group_id) {
            group.remove_member(member_id).await?;
        }
        Ok(())
    }
    
    pub fn commit_offset(&self, group_id: &str, topic: String, partition: u32, offset: u64) -> Result<()> {
        let group = self.get_group(group_id)
            .ok_or_else(|| KafkaError::ConsumerGroupNotFound(group_id.to_string()))?;
        group.commit_offset(topic, partition, offset);
        Ok(())
    }
    
    pub fn get_offset(&self, group_id: &str, topic: &str, partition: u32) -> Result<Option<u64>> {
        let group = self.get_group(group_id)
            .ok_or_else(|| KafkaError::ConsumerGroupNotFound(group_id.to_string()))?;
        Ok(group.get_offset(topic, partition))
    }
}