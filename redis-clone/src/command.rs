use crate::resp::RespValue;
use crate::storage::Storage;

pub struct CommandHandler {
    storage: Storage,
}

impl CommandHandler {
    pub fn new(storage: Storage) -> Self {
        Self { storage }
    }

    pub async fn handle_command(&self, command: RespValue) -> RespValue {
        match command {
            RespValue::Array(Some(parts)) if !parts.is_empty() => {
                let cmd = match &parts[0] {
                    RespValue::BulkString(Some(data)) => {
                        String::from_utf8_lossy(data).to_uppercase()
                    }
                    _ => return RespValue::Error("ERR invalid command format".to_string()),
                };

                match cmd.as_str() {
                    "PING" => self.handle_ping(&parts).await,
                    "GET" => self.handle_get(&parts).await,
                    "SET" => self.handle_set(&parts).await,
                    "INCR" => self.handle_incr(&parts).await,
                    "HSET" => self.handle_hset(&parts).await,
                    "HGET" => self.handle_hget(&parts).await,
                    "DEL" => self.handle_del(&parts).await,
                    "COMMAND" => self.handle_command_info().await,
                    _ => RespValue::Error(format!("ERR unknown command '{}'", cmd)),
                }
            }
            _ => RespValue::Error("ERR invalid command format".to_string()),
        }
    }

    async fn handle_ping(&self, parts: &[RespValue]) -> RespValue {
        if parts.len() > 1 {
            parts[1].clone()
        } else {
            RespValue::SimpleString("PONG".to_string())
        }
    }

    async fn handle_get(&self, parts: &[RespValue]) -> RespValue {
        if parts.len() != 2 {
            return RespValue::Error("ERR wrong number of arguments for 'get' command".to_string());
        }

        let key = match &parts[1] {
            RespValue::BulkString(Some(data)) => String::from_utf8_lossy(data).to_string(),
            _ => return RespValue::Error("ERR invalid key format".to_string()),
        };

        match self.storage.get(&key).await {
            Some(value) => RespValue::BulkString(Some(value)),
            None => RespValue::BulkString(None),
        }
    }

    async fn handle_set(&self, parts: &[RespValue]) -> RespValue {
        if parts.len() < 3 {
            return RespValue::Error("ERR wrong number of arguments for 'set' command".to_string());
        }

        let key = match &parts[1] {
            RespValue::BulkString(Some(data)) => String::from_utf8_lossy(data).to_string(),
            _ => return RespValue::Error("ERR invalid key format".to_string()),
        };

        let value = match &parts[2] {
            RespValue::BulkString(Some(data)) => data.clone(),
            _ => return RespValue::Error("ERR invalid value format".to_string()),
        };

        self.storage.set(key, value).await;
        RespValue::SimpleString("OK".to_string())
    }

    async fn handle_incr(&self, parts: &[RespValue]) -> RespValue {
        if parts.len() != 2 {
            return RespValue::Error("ERR wrong number of arguments for 'incr' command".to_string());
        }

        let key = match &parts[1] {
            RespValue::BulkString(Some(data)) => String::from_utf8_lossy(data).to_string(),
            _ => return RespValue::Error("ERR invalid key format".to_string()),
        };

        match self.storage.incr(&key).await {
            Ok(value) => RespValue::Integer(value),
            Err(msg) => RespValue::Error(msg),
        }
    }

    async fn handle_hset(&self, parts: &[RespValue]) -> RespValue {
        if parts.len() != 4 {
            return RespValue::Error("ERR wrong number of arguments for 'hset' command".to_string());
        }

        let key = match &parts[1] {
            RespValue::BulkString(Some(data)) => String::from_utf8_lossy(data).to_string(),
            _ => return RespValue::Error("ERR invalid key format".to_string()),
        };

        let field = match &parts[2] {
            RespValue::BulkString(Some(data)) => String::from_utf8_lossy(data).to_string(),
            _ => return RespValue::Error("ERR invalid field format".to_string()),
        };

        let value = match &parts[3] {
            RespValue::BulkString(Some(data)) => data.clone(),
            _ => return RespValue::Error("ERR invalid value format".to_string()),
        };

        let is_new = self.storage.hset(key, field, value).await;
        RespValue::Integer(if is_new { 1 } else { 0 })
    }

    async fn handle_hget(&self, parts: &[RespValue]) -> RespValue {
        if parts.len() != 3 {
            return RespValue::Error("ERR wrong number of arguments for 'hget' command".to_string());
        }

        let key = match &parts[1] {
            RespValue::BulkString(Some(data)) => String::from_utf8_lossy(data).to_string(),
            _ => return RespValue::Error("ERR invalid key format".to_string()),
        };

        let field = match &parts[2] {
            RespValue::BulkString(Some(data)) => String::from_utf8_lossy(data).to_string(),
            _ => return RespValue::Error("ERR invalid field format".to_string()),
        };

        match self.storage.hget(&key, &field).await {
            Some(value) => RespValue::BulkString(Some(value)),
            None => RespValue::BulkString(None),
        }
    }

    async fn handle_del(&self, parts: &[RespValue]) -> RespValue {
        if parts.len() < 2 {
            return RespValue::Error("ERR wrong number of arguments for 'del' command".to_string());
        }

        let mut keys = Vec::new();
        for i in 1..parts.len() {
            match &parts[i] {
                RespValue::BulkString(Some(data)) => {
                    keys.push(String::from_utf8_lossy(data).to_string());
                }
                _ => return RespValue::Error("ERR invalid key format".to_string()),
            }
        }

        let count = self.storage.del(&keys).await;
        RespValue::Integer(count as i64)
    }

    async fn handle_command_info(&self) -> RespValue {
        // Return a simplified command info response
        RespValue::Array(Some(vec![]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_bulk_string(s: &str) -> RespValue {
        RespValue::BulkString(Some(s.as_bytes().to_vec()))
    }

    fn create_command(parts: Vec<&str>) -> RespValue {
        RespValue::Array(Some(
            parts.into_iter()
                .map(|s| create_bulk_string(s))
                .collect()
        ))
    }

    #[tokio::test]
    async fn test_ping() {
        let storage = Storage::new();
        let handler = CommandHandler::new(storage);

        // PING without argument
        let cmd = create_command(vec!["PING"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::SimpleString("PONG".to_string()));

        // PING with argument
        let cmd = create_command(vec!["PING", "hello"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, create_bulk_string("hello"));
    }

    #[tokio::test]
    async fn test_get_set() {
        let storage = Storage::new();
        let handler = CommandHandler::new(storage);

        // GET non-existent key
        let cmd = create_command(vec!["GET", "key1"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::BulkString(None));

        // SET key
        let cmd = create_command(vec!["SET", "key1", "value1"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::SimpleString("OK".to_string()));

        // GET existing key
        let cmd = create_command(vec!["GET", "key1"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, create_bulk_string("value1"));

        // Wrong number of arguments
        let cmd = create_command(vec!["GET"]);
        let response = handler.handle_command(cmd).await;
        assert!(matches!(response, RespValue::Error(_)));

        let cmd = create_command(vec!["SET", "key1"]);
        let response = handler.handle_command(cmd).await;
        assert!(matches!(response, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_incr() {
        let storage = Storage::new();
        let handler = CommandHandler::new(storage);

        // INCR non-existent key
        let cmd = create_command(vec!["INCR", "counter"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::Integer(1));

        // INCR again
        let cmd = create_command(vec!["INCR", "counter"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::Integer(2));

        // SET numeric value and INCR
        let cmd = create_command(vec!["SET", "num", "10"]);
        handler.handle_command(cmd).await;
        let cmd = create_command(vec!["INCR", "num"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::Integer(11));

        // Wrong number of arguments
        let cmd = create_command(vec!["INCR"]);
        let response = handler.handle_command(cmd).await;
        assert!(matches!(response, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_hset_hget() {
        let storage = Storage::new();
        let handler = CommandHandler::new(storage);

        // HGET non-existent
        let cmd = create_command(vec!["HGET", "hash1", "field1"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::BulkString(None));

        // HSET new field
        let cmd = create_command(vec!["HSET", "hash1", "field1", "value1"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::Integer(1));

        // HGET existing field
        let cmd = create_command(vec!["HGET", "hash1", "field1"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, create_bulk_string("value1"));

        // HSET existing field (returns 0)
        let cmd = create_command(vec!["HSET", "hash1", "field1", "value2"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::Integer(0));

        // Verify value was updated
        let cmd = create_command(vec!["HGET", "hash1", "field1"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, create_bulk_string("value2"));

        // Wrong number of arguments
        let cmd = create_command(vec!["HSET", "hash1", "field1"]);
        let response = handler.handle_command(cmd).await;
        assert!(matches!(response, RespValue::Error(_)));

        let cmd = create_command(vec!["HGET", "hash1"]);
        let response = handler.handle_command(cmd).await;
        assert!(matches!(response, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_del() {
        let storage = Storage::new();
        let handler = CommandHandler::new(storage);

        // SET some keys
        handler.handle_command(create_command(vec!["SET", "key1", "value1"])).await;
        handler.handle_command(create_command(vec!["SET", "key2", "value2"])).await;
        handler.handle_command(create_command(vec!["SET", "key3", "value3"])).await;

        // DEL single key
        let cmd = create_command(vec!["DEL", "key1"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::Integer(1));

        // Verify deleted
        let cmd = create_command(vec!["GET", "key1"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::BulkString(None));

        // DEL multiple keys
        let cmd = create_command(vec!["DEL", "key2", "key3", "nonexistent"]);
        let response = handler.handle_command(cmd).await;
        assert_eq!(response, RespValue::Integer(2));

        // Wrong number of arguments
        let cmd = create_command(vec!["DEL"]);
        let response = handler.handle_command(cmd).await;
        assert!(matches!(response, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_unknown_command() {
        let storage = Storage::new();
        let handler = CommandHandler::new(storage);

        let cmd = create_command(vec!["UNKNOWN"]);
        let response = handler.handle_command(cmd).await;
        assert!(matches!(response, RespValue::Error(ref msg) if msg.contains("unknown command")));
    }

    #[tokio::test]
    async fn test_invalid_command_format() {
        let storage = Storage::new();
        let handler = CommandHandler::new(storage);

        // Not an array
        let response = handler.handle_command(RespValue::SimpleString("PING".to_string())).await;
        assert!(matches!(response, RespValue::Error(_)));

        // Empty array
        let response = handler.handle_command(RespValue::Array(Some(vec![]))).await;
        assert!(matches!(response, RespValue::Error(_)));

        // Command not a bulk string
        let cmd = RespValue::Array(Some(vec![RespValue::Integer(42)]));
        let response = handler.handle_command(cmd).await;
        assert!(matches!(response, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_command_case_insensitive() {
        let storage = Storage::new();
        let handler = CommandHandler::new(storage);

        // Test various cases
        for cmd_name in &["ping", "PING", "Ping", "pInG"] {
            let cmd = create_command(vec![cmd_name]);
            let response = handler.handle_command(cmd).await;
            assert_eq!(response, RespValue::SimpleString("PONG".to_string()));
        }
    }
}