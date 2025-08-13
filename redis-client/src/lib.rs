mod resp;

use anyhow::Result;
use bytes::BytesMut;
use resp::{RespError, RespValue};
use std::net::SocketAddr;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("Connection error: {0}")]
    Connection(String),
    #[error("Protocol error: {0}")]
    Protocol(String),
    #[error("Redis error: {0}")]
    Redis(String),
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("RESP error: {0}")]
    Resp(#[from] RespError),
}

pub struct RedisClient {
    stream: Mutex<TcpStream>,
    buffer: Mutex<BytesMut>,
}

impl RedisClient {
    pub async fn connect(addr: impl Into<SocketAddr>) -> Result<Self, ClientError> {
        let stream = TcpStream::connect(addr.into())
            .await
            .map_err(|e| ClientError::Connection(e.to_string()))?;

        Ok(Self {
            stream: Mutex::new(stream),
            buffer: Mutex::new(BytesMut::with_capacity(4096)),
        })
    }

    async fn send_command(&self, command: RespValue) -> Result<RespValue, ClientError> {
        let encoded = command.encode();

        // Send command
        {
            let mut stream = self.stream.lock().await;
            stream.write_all(&encoded).await?;
            stream.flush().await?;
        }

        // Read response
        loop {
            let mut buffer = self.buffer.lock().await;
            match RespValue::parse(&mut buffer)? {
                Some(response) => {
                    // Check for Redis errors
                    if let RespValue::Error(msg) = &response {
                        return Err(ClientError::Redis(msg.clone()));
                    }
                    return Ok(response);
                }
                None => {
                    // Need more data
                    drop(buffer); // Release buffer lock before acquiring stream lock
                    let mut stream = self.stream.lock().await;
                    let mut buffer = self.buffer.lock().await;
                    let n = stream.read_buf(&mut *buffer).await?;
                    if n == 0 {
                        return Err(ClientError::Connection("Connection closed".to_string()));
                    }
                }
            }
        }
    }

    fn make_bulk_string(s: &str) -> RespValue {
        RespValue::BulkString(Some(s.as_bytes().to_vec()))
    }

    pub async fn ping(&self) -> Result<String, ClientError> {
        let command = RespValue::Array(Some(vec![Self::make_bulk_string("PING")]));

        match self.send_command(command).await? {
            RespValue::SimpleString(s) => Ok(s),
            _ => Err(ClientError::Protocol(
                "Unexpected response type".to_string(),
            )),
        }
    }

    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ClientError> {
        let command = RespValue::Array(Some(vec![
            Self::make_bulk_string("GET"),
            Self::make_bulk_string(key),
        ]));

        match self.send_command(command).await? {
            RespValue::BulkString(data) => Ok(data),
            _ => Err(ClientError::Protocol(
                "Unexpected response type".to_string(),
            )),
        }
    }

    pub async fn set(&self, key: &str, value: &[u8]) -> Result<(), ClientError> {
        let command = RespValue::Array(Some(vec![
            Self::make_bulk_string("SET"),
            Self::make_bulk_string(key),
            RespValue::BulkString(Some(value.to_vec())),
        ]));

        match self.send_command(command).await? {
            RespValue::SimpleString(s) if s == "OK" => Ok(()),
            _ => Err(ClientError::Protocol("Unexpected response".to_string())),
        }
    }

    pub async fn incr(&self, key: &str) -> Result<i64, ClientError> {
        let command = RespValue::Array(Some(vec![
            Self::make_bulk_string("INCR"),
            Self::make_bulk_string(key),
        ]));

        match self.send_command(command).await? {
            RespValue::Integer(n) => Ok(n),
            _ => Err(ClientError::Protocol(
                "Unexpected response type".to_string(),
            )),
        }
    }

    pub async fn hset(&self, key: &str, field: &str, value: &[u8]) -> Result<bool, ClientError> {
        let command = RespValue::Array(Some(vec![
            Self::make_bulk_string("HSET"),
            Self::make_bulk_string(key),
            Self::make_bulk_string(field),
            RespValue::BulkString(Some(value.to_vec())),
        ]));

        match self.send_command(command).await? {
            RespValue::Integer(n) => Ok(n == 1),
            _ => Err(ClientError::Protocol(
                "Unexpected response type".to_string(),
            )),
        }
    }

    pub async fn hget(&self, key: &str, field: &str) -> Result<Option<Vec<u8>>, ClientError> {
        let command = RespValue::Array(Some(vec![
            Self::make_bulk_string("HGET"),
            Self::make_bulk_string(key),
            Self::make_bulk_string(field),
        ]));

        match self.send_command(command).await? {
            RespValue::BulkString(data) => Ok(data),
            _ => Err(ClientError::Protocol(
                "Unexpected response type".to_string(),
            )),
        }
    }

    pub async fn del(&self, keys: &[&str]) -> Result<usize, ClientError> {
        let mut command_parts = vec![Self::make_bulk_string("DEL")];
        for key in keys {
            command_parts.push(Self::make_bulk_string(key));
        }

        let command = RespValue::Array(Some(command_parts));

        match self.send_command(command).await? {
            RespValue::Integer(n) => Ok(n as usize),
            _ => Err(ClientError::Protocol(
                "Unexpected response type".to_string(),
            )),
        }
    }
}
