use kafka_clone::{
    error::Result,
    protocol::{Protocol, Request, Response},
};
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tracing::{debug, error};

pub struct PooledConnection {
    stream: Option<TcpStream>,
    addr: String,
}

impl PooledConnection {
    pub fn new(addr: String) -> Self {
        Self {
            stream: None,
            addr,
        }
    }
    
    pub async fn send_request(&mut self, request: Request) -> Result<Response> {
        // Get or create connection
        if self.stream.is_none() {
            debug!("Creating new connection to {}", self.addr);
            let stream = TcpStream::connect(&self.addr).await?;
            self.stream = Some(stream);
        }
        
        let stream = self.stream.as_mut().unwrap();
        
        // Send request and receive response
        match Protocol::send_request(stream, &request).await {
            Ok(_) => {
                match Protocol::receive_response(stream).await {
                    Ok(response) => Ok(response),
                    Err(e) => {
                        error!("Failed to receive response: {}", e);
                        // Connection is broken, remove it
                        self.stream = None;
                        Err(e)
                    }
                }
            }
            Err(e) => {
                error!("Failed to send request: {}", e);
                // Connection is broken, remove it
                self.stream = None;
                Err(e)
            }
        }
    }
}

pub struct ConnectionPool {
    connection: Arc<Mutex<PooledConnection>>,
}

impl ConnectionPool {
    pub fn new(addr: String) -> Self {
        Self {
            connection: Arc::new(Mutex::new(PooledConnection::new(addr))),
        }
    }
    
    pub async fn send_request(&self, request: Request) -> Result<Response> {
        let mut conn = self.connection.lock().await;
        
        // Retry once if connection fails
        match conn.send_request(request.clone()).await {
            Ok(response) => Ok(response),
            Err(_) => {
                // Retry with fresh connection
                debug!("Retrying request with new connection");
                conn.send_request(request).await
            }
        }
    }
}