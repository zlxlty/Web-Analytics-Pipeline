#[cfg(test)]
mod tests {
    use crate::{topic::{Topic, TopicConfig}, message::Message};
    
    #[test]
    fn test_topic_creation() {
        let config = TopicConfig {
            name: "test-topic".to_string(),
            partitions: 4,
            ..Default::default()
        };
        
        let topic = Topic::new(config);
        
        assert_eq!(topic.get_partition_count(), 4);
        assert_eq!(topic.get_all_partitions(), vec![0, 1, 2, 3]);
        
        // Verify all partitions exist
        for i in 0..4 {
            assert!(topic.get_partition(i).is_ok());
        }
        
        // Non-existent partition
        assert!(topic.get_partition(4).is_err());
    }
    
    #[test]
    fn test_topic_partitioning() {
        let config = TopicConfig {
            name: "test-topic".to_string(),
            partitions: 3,
            ..Default::default()
        };
        
        let topic = Topic::new(config);
        
        // Test key-based partitioning
        let key1 = b"key1";
        let key2 = b"key2";
        let key3 = b"key1"; // Same as key1
        
        let msg1 = Message::new(Some(key1.to_vec()), b"value1".to_vec());
        let msg2 = Message::new(Some(key2.to_vec()), b"value2".to_vec());
        let msg3 = Message::new(Some(key3.to_vec()), b"value3".to_vec());
        
        let (p1, _) = topic.append_to_partition(msg1, Some(key1)).unwrap();
        let (p2, _) = topic.append_to_partition(msg2, Some(key2)).unwrap();
        let (p3, _) = topic.append_to_partition(msg3, Some(key3)).unwrap();
        
        // Same key should go to same partition
        assert_eq!(p1, p3);
        
        // Different keys might go to different partitions
        // (not guaranteed, but likely with our simple hash)
    }
    
    #[test]
    fn test_topic_round_robin() {
        let config = TopicConfig {
            name: "test-topic".to_string(),
            partitions: 3,
            ..Default::default()
        };
        
        let topic = Topic::new(config);
        
        // Messages without keys should be distributed round-robin
        let mut partition_counts = vec![0; 3];
        
        for i in 0..30 {
            let msg = Message::new(None, format!("msg{}", i).into_bytes());
            let (partition, _) = topic.append_to_partition(msg, None).unwrap();
            partition_counts[partition as usize] += 1;
        }
        
        // Each partition should have roughly equal messages
        for count in partition_counts {
            assert!(count >= 8 && count <= 12); // Allow some variance
        }
    }
    
    #[test]
    fn test_topic_operations() {
        let config = TopicConfig {
            name: "test-topic".to_string(),
            partitions: 2,
            ..Default::default()
        };
        
        let topic = Topic::new(config);
        
        // Append to specific partition
        let msg = Message::new(None, b"test".to_vec());
        let offset = topic.append(0, msg).unwrap();
        assert_eq!(offset, 0);
        
        // Read from partition
        let messages = topic.read(0, 0, 10).unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].value, b"test");
        
        // Get latest offset
        let latest = topic.get_latest_offset(0).unwrap();
        assert_eq!(latest, 1);
        
        // Verify other partition is empty
        let latest = topic.get_latest_offset(1).unwrap();
        assert_eq!(latest, 0);
    }
}