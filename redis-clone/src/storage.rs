use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
pub enum StorageValue {
    String(Vec<u8>),
    Hash(HashMap<String, Vec<u8>>),
}

#[derive(Clone)]
pub struct Storage {
    data: Arc<RwLock<HashMap<String, StorageValue>>>,
}

impl Storage {
    pub fn new() -> Self {
        Self {
            data: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn get(&self, key: &str) -> Option<Vec<u8>> {
        let data = self.data.read().await;
        match data.get(key) {
            Some(StorageValue::String(value)) => Some(value.clone()),
            _ => None,
        }
    }

    pub async fn set(&self, key: String, value: Vec<u8>) {
        let mut data = self.data.write().await;
        data.insert(key, StorageValue::String(value));
    }

    pub async fn incr(&self, key: &str) -> Result<i64, String> {
        let mut data = self.data.write().await;
        
        let current = match data.get(key) {
            Some(StorageValue::String(value)) => {
                let s = String::from_utf8_lossy(value);
                s.trim().parse::<i64>().unwrap_or(0)
            }
            None => 0,
            _ => return Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
        };

        let new_value = current + 1;
        data.insert(key.to_string(), StorageValue::String(new_value.to_string().into_bytes()));
        Ok(new_value)
    }

    pub async fn hset(&self, key: String, field: String, value: Vec<u8>) -> bool {
        let mut data = self.data.write().await;
        
        let is_new = match data.get_mut(&key) {
            Some(StorageValue::Hash(hash)) => {
                let was_new = !hash.contains_key(&field);
                hash.insert(field, value);
                was_new
            }
            Some(_) => {
                // Wrong type, but for simplicity we'll overwrite
                let mut hash = HashMap::new();
                hash.insert(field, value);
                data.insert(key, StorageValue::Hash(hash));
                true
            }
            None => {
                let mut hash = HashMap::new();
                hash.insert(field, value);
                data.insert(key, StorageValue::Hash(hash));
                true
            }
        };
        
        is_new
    }

    pub async fn hget(&self, key: &str, field: &str) -> Option<Vec<u8>> {
        let data = self.data.read().await;
        match data.get(key) {
            Some(StorageValue::Hash(hash)) => hash.get(field).cloned(),
            _ => None,
        }
    }

    pub async fn del(&self, keys: &[String]) -> usize {
        let mut data = self.data.write().await;
        let mut count = 0;
        for key in keys {
            if data.remove(key).is_some() {
                count += 1;
            }
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_get_set() {
        let storage = Storage::new();
        
        // Test get on non-existent key
        assert_eq!(storage.get("key1").await, None);
        
        // Test set and get
        storage.set("key1".to_string(), b"value1".to_vec()).await;
        assert_eq!(storage.get("key1").await, Some(b"value1".to_vec()));
        
        // Test overwrite
        storage.set("key1".to_string(), b"value2".to_vec()).await;
        assert_eq!(storage.get("key1").await, Some(b"value2".to_vec()));
    }

    #[tokio::test]
    async fn test_incr() {
        let storage = Storage::new();
        
        // Test incr on non-existent key (should start at 0)
        assert_eq!(storage.incr("counter").await.unwrap(), 1);
        assert_eq!(storage.incr("counter").await.unwrap(), 2);
        assert_eq!(storage.incr("counter").await.unwrap(), 3);
        
        // Test incr on string number
        storage.set("num".to_string(), b"10".to_vec()).await;
        assert_eq!(storage.incr("num").await.unwrap(), 11);
        
        // Test incr on hash (wrong type)
        storage.hset("hash".to_string(), "field".to_string(), b"value".to_vec()).await;
        assert!(storage.incr("hash").await.is_err());
    }

    #[tokio::test]
    async fn test_hset_hget() {
        let storage = Storage::new();
        
        // Test hget on non-existent key
        assert_eq!(storage.hget("hash1", "field1").await, None);
        
        // Test hset and hget
        assert!(storage.hset("hash1".to_string(), "field1".to_string(), b"value1".to_vec()).await);
        assert_eq!(storage.hget("hash1", "field1").await, Some(b"value1".to_vec()));
        
        // Test hset returns false when updating existing field
        assert!(!storage.hset("hash1".to_string(), "field1".to_string(), b"value2".to_vec()).await);
        assert_eq!(storage.hget("hash1", "field1").await, Some(b"value2".to_vec()));
        
        // Test multiple fields
        assert!(storage.hset("hash1".to_string(), "field2".to_string(), b"value3".to_vec()).await);
        assert_eq!(storage.hget("hash1", "field2").await, Some(b"value3".to_vec()));
        assert_eq!(storage.hget("hash1", "field1").await, Some(b"value2".to_vec()));
        
        // Test hget on string value (wrong type)
        storage.set("string1".to_string(), b"value".to_vec()).await;
        assert_eq!(storage.hget("string1", "field").await, None);
    }

    #[tokio::test]
    async fn test_del() {
        let storage = Storage::new();
        
        // Set up some test data
        storage.set("key1".to_string(), b"value1".to_vec()).await;
        storage.set("key2".to_string(), b"value2".to_vec()).await;
        storage.hset("hash1".to_string(), "field1".to_string(), b"value".to_vec()).await;
        
        // Test delete single key
        assert_eq!(storage.del(&["key1".to_string()]).await, 1);
        assert_eq!(storage.get("key1").await, None);
        
        // Test delete multiple keys
        assert_eq!(storage.del(&["key2".to_string(), "hash1".to_string()]).await, 2);
        assert_eq!(storage.get("key2").await, None);
        assert_eq!(storage.hget("hash1", "field1").await, None);
        
        // Test delete non-existent keys
        assert_eq!(storage.del(&["nonexistent".to_string()]).await, 0);
        
        // Test delete mix of existing and non-existing
        storage.set("key3".to_string(), b"value3".to_vec()).await;
        assert_eq!(storage.del(&["key3".to_string(), "nonexistent".to_string()]).await, 1);
    }

    #[tokio::test]
    async fn test_wrong_type_overwrite() {
        let storage = Storage::new();
        
        // Set a string value
        storage.set("key1".to_string(), b"value1".to_vec()).await;
        
        // Overwrite with hash (should work based on current implementation)
        assert!(storage.hset("key1".to_string(), "field1".to_string(), b"hashvalue".to_vec()).await);
        assert_eq!(storage.hget("key1", "field1").await, Some(b"hashvalue".to_vec()));
        
        // Original string value should be gone
        assert_eq!(storage.get("key1").await, None);
    }

    #[tokio::test]
    async fn test_concurrent_access() {
        let storage = Storage::new();
        let storage_clone = storage.clone();
        
        // Test concurrent writes
        let handle1 = tokio::spawn(async move {
            for i in 0..100 {
                storage.set(format!("key{}", i), format!("value{}", i).into_bytes()).await;
            }
        });
        
        let handle2 = tokio::spawn(async move {
            for i in 0..100 {
                storage_clone.incr(&format!("counter{}", i % 10)).await.unwrap();
            }
        });
        
        handle1.await.unwrap();
        handle2.await.unwrap();
    }
}