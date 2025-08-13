use crate::{error::Result, message::Message, KafkaError};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, ToSocketAddrs};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Request {
    CreateTopic {
        name: String,
        partitions: u32,
        replication_factor: u32,
    },
    DeleteTopic {
        name: String,
    },
    ListTopics,
    Produce {
        topic: String,
        messages: Vec<(Option<Vec<u8>>, Vec<u8>)>,
        partition_key: Option<Vec<u8>>,
    },
    Fetch {
        topic: String,
        partition: u32,
        offset: u64,
        max_messages: usize,
    },
    ListPartitions {
        topic: String,
    },
    GetLatestOffset {
        topic: String,
        partition: u32,
    },
    CommitOffset {
        consumer_group: String,
        topic: String,
        partition: u32,
        offset: u64,
    },
    FetchOffset {
        consumer_group: String,
        topic: String,
        partition: u32,
    },
    JoinGroup {
        group_id: String,
        member_id: String,
    },
    LeaveGroup {
        group_id: String,
        member_id: String,
    },
    Heartbeat {
        group_id: String,
        member_id: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Response {
    Success,
    Error(String),
    TopicCreated,
    TopicDeleted,
    Topics(Vec<String>),
    ProduceResult {
        partition: u32,
        base_offset: u64,
        message_count: usize,
    },
    Messages(Vec<Message>),
    Partitions(Vec<u32>),
    Offset(u64),
    CommitSuccess,
    GroupJoined {
        generation_id: u32,
        member_id: String,
        leader_id: String,
        members: Vec<String>,
    },
    GroupLeft,
    HeartbeatAck,
}

pub struct Protocol;

impl Protocol {
    pub async fn send_request(stream: &mut TcpStream, request: &Request) -> Result<()> {
        let data = bincode::serialize(request)?;
        let len = data.len() as u32;
        
        stream.write_all(&len.to_be_bytes()).await?;
        stream.write_all(&data).await?;
        stream.flush().await?;
        
        Ok(())
    }
    
    pub async fn receive_request(stream: &mut TcpStream) -> Result<Request> {
        let mut len_bytes = [0u8; 4];
        stream.read_exact(&mut len_bytes).await?;
        let len = u32::from_be_bytes(len_bytes) as usize;
        
        if len > 100 * 1024 * 1024 {
            return Err(KafkaError::ProtocolError("Message too large".to_string()));
        }
        
        let mut data = vec![0u8; len];
        stream.read_exact(&mut data).await?;
        
        let request = bincode::deserialize(&data)?;
        Ok(request)
    }
    
    pub async fn send_response(stream: &mut TcpStream, response: &Response) -> Result<()> {
        let data = bincode::serialize(response)?;
        let len = data.len() as u32;
        
        stream.write_all(&len.to_be_bytes()).await?;
        stream.write_all(&data).await?;
        stream.flush().await?;
        
        Ok(())
    }
    
    pub async fn receive_response(stream: &mut TcpStream) -> Result<Response> {
        let mut len_bytes = [0u8; 4];
        stream.read_exact(&mut len_bytes).await?;
        let len = u32::from_be_bytes(len_bytes) as usize;
        
        if len > 100 * 1024 * 1024 {
            return Err(KafkaError::ProtocolError("Message too large".to_string()));
        }
        
        let mut data = vec![0u8; len];
        stream.read_exact(&mut data).await?;
        
        let response = bincode::deserialize(&data)?;
        Ok(response)
    }
}

pub struct KafkaClient {
    addr: String,
}

impl KafkaClient {
    pub fn new<A: ToSocketAddrs + ToString>(addr: A) -> Self {
        Self {
            addr: addr.to_string(),
        }
    }
    
    pub async fn send_request(&self, request: Request) -> Result<Response> {
        let mut stream = TcpStream::connect(&self.addr).await?;
        Protocol::send_request(&mut stream, &request).await?;
        Protocol::receive_response(&mut stream).await
    }
}