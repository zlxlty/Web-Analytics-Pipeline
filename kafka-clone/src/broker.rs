use crate::{
    consumer::ConsumerGroupManager,
    error::Result,
    message::Message,
    protocol::{Protocol, Request, Response},
    topic::{Topic, TopicConfig},
};
use dashmap::DashMap;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, error, info};

pub struct KafkaBroker {
    topics: Arc<DashMap<String, Arc<Topic>>>,
    consumer_groups: Arc<ConsumerGroupManager>,
    config: BrokerConfig,
}

#[derive(Debug, Clone)]
pub struct BrokerConfig {
    pub host: String,
    pub port: u16,
    pub num_io_threads: usize,
    pub max_connections: usize,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 9092,
            num_io_threads: 4,
            max_connections: 1000,
        }
    }
}

impl KafkaBroker {
    pub fn new(config: BrokerConfig) -> Self {
        Self {
            topics: Arc::new(DashMap::new()),
            consumer_groups: Arc::new(ConsumerGroupManager::new()),
            config,
        }
    }
    
    pub async fn start(&self) -> Result<()> {
        let addr = format!("{}:{}", self.config.host, self.config.port);
        let listener = TcpListener::bind(&addr).await?;
        info!("Kafka broker listening on {}", addr);
        
        loop {
            match listener.accept().await {
                Ok((stream, addr)) => {
                    info!("New connection from {}", addr);
                    let broker = self.clone();
                    tokio::spawn(async move {
                        if let Err(e) = broker.handle_connection(stream).await {
                            error!("Connection error: {}", e);
                        }
                    });
                }
                Err(e) => {
                    error!("Failed to accept connection: {}", e);
                }
            }
        }
    }
    
    async fn handle_connection(&self, mut stream: TcpStream) -> Result<()> {
        loop {
            match Protocol::receive_request(&mut stream).await {
                Ok(request) => {
                    let response = self.handle_request(request).await;
                    Protocol::send_response(&mut stream, &response).await?;
                }
                Err(e) => {
                    // Check if this is a normal disconnect (EOF)
                    let error_string = e.to_string();
                    if error_string.contains("UnexpectedEof") || error_string.contains("early eof") {
                        // This is normal when client closes connection after a request
                        debug!("Client disconnected normally");
                        break;
                    }
                    error!("Failed to receive request: {}", e);
                    break;
                }
            }
        }
        Ok(())
    }
    
    async fn handle_request(&self, request: Request) -> Response {
        match request {
            Request::CreateTopic { name, partitions, replication_factor } => {
                self.create_topic(name, partitions, replication_factor)
            }
            Request::DeleteTopic { name } => {
                self.delete_topic(name)
            }
            Request::ListTopics => {
                self.list_topics()
            }
            Request::Produce { topic, messages, partition_key } => {
                self.produce(topic, messages, partition_key).await
            }
            Request::Fetch { topic, partition, offset, max_messages } => {
                self.fetch(topic, partition, offset, max_messages)
            }
            Request::ListPartitions { topic } => {
                self.list_partitions(topic)
            }
            Request::GetLatestOffset { topic, partition } => {
                self.get_latest_offset(topic, partition)
            }
            Request::CommitOffset { consumer_group, topic, partition, offset } => {
                self.commit_offset(consumer_group, topic, partition, offset)
            }
            Request::FetchOffset { consumer_group, topic, partition } => {
                self.fetch_offset(consumer_group, topic, partition)
            }
            Request::JoinGroup { group_id, member_id } => {
                self.join_group(group_id, member_id).await
            }
            Request::LeaveGroup { group_id, member_id } => {
                self.leave_group(group_id, member_id).await
            }
            Request::Heartbeat { group_id, member_id } => {
                self.heartbeat(group_id, member_id).await
            }
        }
    }
    
    fn create_topic(&self, name: String, partitions: u32, replication_factor: u32) -> Response {
        if self.topics.contains_key(&name) {
            return Response::Error(format!("Topic {} already exists", name));
        }
        
        let config = TopicConfig {
            name: name.clone(),
            partitions,
            replication_factor,
            ..Default::default()
        };
        
        let topic = Arc::new(Topic::new(config));
        self.topics.insert(name.clone(), topic);
        
        info!("Created topic {} with {} partitions", name, partitions);
        Response::TopicCreated
    }
    
    fn delete_topic(&self, name: String) -> Response {
        if self.topics.remove(&name).is_some() {
            info!("Deleted topic {}", name);
            Response::TopicDeleted
        } else {
            Response::Error(format!("Topic {} not found", name))
        }
    }
    
    fn list_topics(&self) -> Response {
        let topics: Vec<String> = self.topics.iter()
            .map(|entry| entry.key().clone())
            .collect();
        Response::Topics(topics)
    }
    
    async fn produce(&self, topic_name: String, messages: Vec<(Option<Vec<u8>>, Vec<u8>)>, partition_key: Option<Vec<u8>>) -> Response {
        let topic = match self.topics.get(&topic_name) {
            Some(t) => t.value().clone(),
            None => return Response::Error(format!("Topic {} not found", topic_name)),
        };
        
        let mut base_offset = 0;
        let mut partition_id = 0;
        
        for (i, (key, value)) in messages.iter().enumerate() {
            let message = Message::new(key.clone(), value.clone());
            
            match topic.append_to_partition(message, partition_key.as_deref().or(key.as_deref())) {
                Ok((pid, offset)) => {
                    if i == 0 {
                        base_offset = offset;
                        partition_id = pid;
                    }
                }
                Err(e) => {
                    return Response::Error(format!("Failed to produce message: {}", e));
                }
            }
        }
        
        Response::ProduceResult {
            partition: partition_id,
            base_offset,
            message_count: messages.len(),
        }
    }
    
    fn fetch(&self, topic_name: String, partition: u32, offset: u64, max_messages: usize) -> Response {
        let topic = match self.topics.get(&topic_name) {
            Some(t) => t.value().clone(),
            None => return Response::Error(format!("Topic {} not found", topic_name)),
        };
        
        match topic.read(partition, offset, max_messages) {
            Ok(messages) => Response::Messages(messages),
            Err(e) => Response::Error(format!("Failed to fetch messages: {}", e)),
        }
    }
    
    fn list_partitions(&self, topic_name: String) -> Response {
        let topic = match self.topics.get(&topic_name) {
            Some(t) => t.value().clone(),
            None => return Response::Error(format!("Topic {} not found", topic_name)),
        };
        
        Response::Partitions(topic.get_all_partitions())
    }
    
    fn get_latest_offset(&self, topic_name: String, partition: u32) -> Response {
        let topic = match self.topics.get(&topic_name) {
            Some(t) => t.value().clone(),
            None => return Response::Error(format!("Topic {} not found", topic_name)),
        };
        
        match topic.get_latest_offset(partition) {
            Ok(offset) => Response::Offset(offset),
            Err(e) => Response::Error(format!("Failed to get offset: {}", e)),
        }
    }
    
    fn commit_offset(&self, consumer_group: String, topic: String, partition: u32, offset: u64) -> Response {
        match self.consumer_groups.commit_offset(&consumer_group, topic, partition, offset) {
            Ok(_) => Response::CommitSuccess,
            Err(e) => Response::Error(format!("Failed to commit offset: {}", e)),
        }
    }
    
    fn fetch_offset(&self, consumer_group: String, topic: String, partition: u32) -> Response {
        match self.consumer_groups.get_offset(&consumer_group, &topic, partition) {
            Ok(Some(offset)) => Response::Offset(offset),
            Ok(None) => Response::Offset(0), // Default to beginning
            Err(e) => Response::Error(format!("Failed to fetch offset: {}", e)),
        }
    }
    
    async fn join_group(&self, group_id: String, member_id: String) -> Response {
        info!("Consumer {} joining group {}", member_id, group_id);
        match self.consumer_groups.join_group(group_id.clone(), member_id).await {
            Ok((generation_id, member_id, leader_id, members)) => {
                info!("Consumer {} joined group {} as generation {}", member_id, group_id, generation_id);
                Response::GroupJoined {
                    generation_id,
                    member_id,
                    leader_id,
                    members,
                }
            }
            Err(e) => Response::Error(format!("Failed to join group: {}", e)),
        }
    }
    
    async fn leave_group(&self, group_id: String, member_id: String) -> Response {
        match self.consumer_groups.leave_group(&group_id, &member_id).await {
            Ok(_) => Response::GroupLeft,
            Err(e) => Response::Error(format!("Failed to leave group: {}", e)),
        }
    }
    
    async fn heartbeat(&self, group_id: String, member_id: String) -> Response {
        // In a real implementation, we'd track heartbeats and remove inactive members
        if let Some(group) = self.consumer_groups.get_group(&group_id) {
            let members = group.get_members().await;
            if members.contains(&member_id) {
                Response::HeartbeatAck
            } else {
                Response::Error("Member not in group".to_string())
            }
        } else {
            Response::Error("Group not found".to_string())
        }
    }
}

impl Clone for KafkaBroker {
    fn clone(&self) -> Self {
        Self {
            topics: self.topics.clone(),
            consumer_groups: self.consumer_groups.clone(),
            config: self.config.clone(),
        }
    }
}