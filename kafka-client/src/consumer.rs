use crate::connection::ConnectionPool;
use kafka_clone::{
    error::Result,
    message::Message,
    protocol::{Request, Response},
    KafkaError,
};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{interval, Duration};
use tracing::{debug, error, info};

#[derive(Debug, Clone)]
pub struct ConsumerConfig {
    pub group_id: String,
    pub enable_auto_commit: bool,
    pub auto_commit_interval_ms: u64,
    pub session_timeout_ms: u64,
    pub heartbeat_interval_ms: u64,
    pub max_poll_records: usize,
    pub fetch_min_bytes: usize,
    pub fetch_max_wait_ms: u64,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        Self {
            group_id: String::new(),
            enable_auto_commit: true,
            auto_commit_interval_ms: 5000,
            session_timeout_ms: 10000,
            heartbeat_interval_ms: 3000,
            max_poll_records: 500,
            fetch_min_bytes: 1,
            fetch_max_wait_ms: 500,
        }
    }
}

#[derive(Debug)]
struct TopicPartition {
    topic: String,
    partition: u32,
}

#[derive(Debug)]
struct ConsumerState {
    member_id: String,
    generation_id: u32,
    subscriptions: Vec<String>,
    assignments: Vec<TopicPartition>,
    offsets: HashMap<(String, u32), u64>,
}

pub struct Consumer {
    pool: Arc<ConnectionPool>,
    config: ConsumerConfig,
    state: Arc<RwLock<ConsumerState>>,
}

impl Consumer {
    pub fn new(broker_addr: String, config: ConsumerConfig) -> Self {
        let consumer = Self {
            pool: Arc::new(ConnectionPool::new(broker_addr.clone())),
            config: config.clone(),
            state: Arc::new(RwLock::new(ConsumerState {
                member_id: format!("consumer-{}", uuid::Uuid::new_v4()),
                generation_id: 0,
                subscriptions: Vec::new(),
                assignments: Vec::new(),
                offsets: HashMap::new(),
            })),
        };
        
        // Start heartbeat task
        let pool = consumer.pool.clone();
        let state = consumer.state.clone();
        let group_id = config.group_id.clone();
        let heartbeat_interval = config.heartbeat_interval_ms;
        
        tokio::spawn(async move {
            let mut interval = interval(Duration::from_millis(heartbeat_interval));
            loop {
                interval.tick().await;
                let member_id = state.read().await.member_id.clone();
                
                let request = Request::Heartbeat {
                    group_id: group_id.clone(),
                    member_id,
                };
                
                if let Err(e) = pool.send_request(request).await {
                    error!("Heartbeat failed: {}", e);
                }
            }
        });
        
        // Start auto-commit task if enabled
        if config.enable_auto_commit {
            let pool = consumer.pool.clone();
            let state = consumer.state.clone();
            let group_id = config.group_id.clone();
            let commit_interval = config.auto_commit_interval_ms;
            
            tokio::spawn(async move {
                let mut interval = interval(Duration::from_millis(commit_interval));
                loop {
                    interval.tick().await;
                    Self::auto_commit(&pool, &state, &group_id).await;
                }
            });
        }
        
        consumer
    }
    
    pub async fn subscribe(&self, topics: Vec<String>) -> Result<()> {
        let mut state = self.state.write().await;
        state.subscriptions = topics.clone();
        
        // Join consumer group
        let request = Request::JoinGroup {
            group_id: self.config.group_id.clone(),
            member_id: state.member_id.clone(),
        };
        
        match self.pool.send_request(request).await? {
            Response::GroupJoined { generation_id, member_id, leader_id, members } => {
                state.generation_id = generation_id;
                state.member_id = member_id.clone();
                
                info!(
                    "Joined consumer group {} as member {} (generation {})",
                    self.config.group_id, member_id, generation_id
                );
                
                let is_leader = member_id == leader_id;
                let topics_copy = topics.clone();
                let members_copy = members.clone();
                
                // Drop the write lock before calling assign_partitions
                drop(state);
                
                // Simple partition assignment: distribute partitions evenly
                if is_leader {
                    // We're the leader, do assignment
                    self.assign_partitions(&topics_copy, &members_copy).await?;
                }
                
                Ok(())
            }
            Response::Error(e) => Err(KafkaError::ConsumerError(e)),
            _ => Err(KafkaError::ProtocolError("Unexpected response".to_string())),
        }
    }
    
    async fn assign_partitions(&self, topics: &[String], members: &[String]) -> Result<()> {
        let mut all_partitions = Vec::new();
        
        // Get all partitions for subscribed topics
        for topic in topics {
            let request = Request::ListPartitions { topic: topic.clone() };
            match self.pool.send_request(request).await? {
                Response::Partitions(partitions) => {
                    for partition in partitions {
                        all_partitions.push(TopicPartition {
                            topic: topic.clone(),
                            partition,
                        });
                    }
                }
                _ => return Err(KafkaError::ProtocolError("Failed to list partitions".to_string())),
            }
        }
        
        // Simple round-robin assignment
        let member_count = members.len();
        let mut state = self.state.write().await;
        state.assignments.clear();
        
        for (i, tp) in all_partitions.iter().enumerate() {
            if members[i % member_count] == state.member_id {
                state.assignments.push(TopicPartition {
                    topic: tp.topic.clone(),
                    partition: tp.partition,
                });
            }
        }
        
        debug!(
            "Assigned {} partitions to consumer {}",
            state.assignments.len(),
            state.member_id
        );
        
        Ok(())
    }
    
    pub async fn poll(&self, _timeout_ms: u64) -> Result<Vec<Message>> {
        let state = self.state.read().await;
        let mut all_messages = Vec::new();
        let mut offset_updates = Vec::new();
        
        for assignment in &state.assignments {
            let offset = state.offsets
                .get(&(assignment.topic.clone(), assignment.partition))
                .copied()
                .unwrap_or(0);
                
            let request = Request::Fetch {
                topic: assignment.topic.clone(),
                partition: assignment.partition,
                offset,
                max_messages: self.config.max_poll_records,
            };
            
            match self.pool.send_request(request).await? {
                Response::Messages(messages) => {
                    if !messages.is_empty() {
                        // Update offset to last message + 1
                        let last_offset = messages.last().unwrap().offset.unwrap_or(offset);
                        offset_updates.push((assignment.topic.clone(), assignment.partition, last_offset + 1));
                        
                        all_messages.extend(messages);
                    }
                }
                Response::Error(e) => {
                    error!("Failed to fetch from {}:{} - {}", assignment.topic, assignment.partition, e);
                }
                _ => {
                    error!("Unexpected response for fetch request");
                }
            }
            
            if all_messages.len() >= self.config.max_poll_records {
                break;
            }
        }
        
        drop(state);
        
        // Apply offset updates
        for (topic, partition, offset) in offset_updates {
            self.update_offset(&topic, partition, offset).await;
        }
        
        Ok(all_messages)
    }
    
    async fn update_offset(&self, topic: &str, partition: u32, offset: u64) {
        let mut state = self.state.write().await;
        state.offsets.insert((topic.to_string(), partition), offset);
    }
    
    pub async fn commit(&self) -> Result<()> {
        let state = self.state.read().await;
        
        for ((topic, partition), offset) in &state.offsets {
            let request = Request::CommitOffset {
                consumer_group: self.config.group_id.clone(),
                topic: topic.clone(),
                partition: *partition,
                offset: *offset,
            };
            
            match self.pool.send_request(request).await? {
                Response::CommitSuccess => {
                    debug!("Committed offset {} for {}:{}", offset, topic, partition);
                }
                Response::Error(e) => {
                    return Err(KafkaError::ConsumerError(format!("Failed to commit offset: {}", e)));
                }
                _ => {
                    return Err(KafkaError::ProtocolError("Unexpected response".to_string()));
                }
            }
        }
        
        Ok(())
    }
    
    async fn auto_commit(pool: &Arc<ConnectionPool>, state: &Arc<RwLock<ConsumerState>>, group_id: &str) {
        let state = state.read().await;
        
        for ((topic, partition), offset) in &state.offsets {
            let request = Request::CommitOffset {
                consumer_group: group_id.to_string(),
                topic: topic.clone(),
                partition: *partition,
                offset: *offset,
            };
            
            if let Err(e) = pool.send_request(request).await {
                error!("Auto-commit failed for {}:{} - {}", topic, partition, e);
            }
        }
    }
    
    pub async fn close(&self) -> Result<()> {
        let state = self.state.read().await;
        
        let request = Request::LeaveGroup {
            group_id: self.config.group_id.clone(),
            member_id: state.member_id.clone(),
        };
        
        match self.pool.send_request(request).await? {
            Response::GroupLeft => {
                info!("Left consumer group {}", self.config.group_id);
                Ok(())
            }
            Response::Error(e) => Err(KafkaError::ConsumerError(e)),
            _ => Err(KafkaError::ProtocolError("Unexpected response".to_string())),
        }
    }
}