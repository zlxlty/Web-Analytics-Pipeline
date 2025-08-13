mod command;
mod resp;
mod storage;

use anyhow::Result;
use bytes::BytesMut;
use command::CommandHandler;
use resp::RespValue;
use storage::Storage;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{error, info, warn};

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt::init();

    let addr = "127.0.0.1:6379";
    let listener = TcpListener::bind(addr).await?;
    info!("Redis clone listening on {}", addr);

    let storage = Storage::new();

    loop {
        let (stream, peer_addr) = listener.accept().await?;
        info!("New connection from {}", peer_addr);

        let storage = storage.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, storage).await {
                error!("Error handling connection from {}: {}", peer_addr, e);
            }
            info!("Connection from {} closed", peer_addr);
        });
    }
}

async fn handle_connection(mut stream: TcpStream, storage: Storage) -> Result<()> {
    let command_handler = CommandHandler::new(storage);
    let mut buffer = BytesMut::with_capacity(4096);

    loop {
        // Read data from the stream
        let n = stream.read_buf(&mut buffer).await?;
        if n == 0 {
            // Connection closed
            break;
        }

        // Parse commands from the buffer
        loop {
            match RespValue::parse(&mut buffer) {
                Ok(Some(command)) => {
                    // Handle the command
                    let response = command_handler.handle_command(command).await;
                    
                    // Send response
                    stream.write_all(&response.encode()).await?;
                    stream.flush().await?;
                }
                Ok(None) => {
                    // Need more data
                    break;
                }
                Err(e) => {
                    warn!("Parse error: {}", e);
                    let error_response = RespValue::Error(format!("ERR {}", e));
                    stream.write_all(&error_response.encode()).await?;
                    stream.flush().await?;
                    buffer.clear();
                    break;
                }
            }
        }
    }

    Ok(())
}