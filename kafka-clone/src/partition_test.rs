#[cfg(test)]
mod tests {
    use crate::{partition::Partition, message::Message};
    
    #[test]
    fn test_partition_append_and_read() {
        let partition = Partition::new(0, "test-topic".to_string());
        
        // Append messages
        let msg1 = Message::new(None, b"message1".to_vec());
        let msg2 = Message::new(Some(b"key2".to_vec()), b"message2".to_vec());
        let msg3 = Message::new(None, b"message3".to_vec());
        
        let offset1 = partition.append(msg1).unwrap();
        let offset2 = partition.append(msg2).unwrap();
        let offset3 = partition.append(msg3).unwrap();
        
        assert_eq!(offset1, 0);
        assert_eq!(offset2, 1);
        assert_eq!(offset3, 2);
        
        // Read messages
        let messages = partition.read(0, 2).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].value, b"message1");
        assert_eq!(messages[1].value, b"message2");
        
        // Read from middle
        let messages = partition.read(1, 10).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].value, b"message2");
        assert_eq!(messages[1].value, b"message3");
        
        // Read beyond end
        let messages = partition.read(3, 10).unwrap();
        assert_eq!(messages.len(), 0);
    }
    
    #[test]
    fn test_partition_offsets() {
        let partition = Partition::new(0, "test-topic".to_string());
        
        assert_eq!(partition.get_latest_offset(), 0);
        assert_eq!(partition.get_message_count(), 0);
        
        // Add messages
        for i in 0..5 {
            let msg = Message::new(None, format!("msg{}", i).into_bytes());
            partition.append(msg).unwrap();
        }
        
        assert_eq!(partition.get_latest_offset(), 5);
        assert_eq!(partition.get_message_count(), 5);
        
        // Get messages from offset
        let messages = partition.get_messages_from(2).unwrap();
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[0].offset, Some(2));
        assert_eq!(messages[0].value, b"msg2");
    }
    
    #[test]
    fn test_partition_truncate() {
        let partition = Partition::new(0, "test-topic".to_string());
        
        // Add messages
        for i in 0..10 {
            let msg = Message::new(None, format!("msg{}", i).into_bytes());
            partition.append(msg).unwrap();
        }
        
        assert_eq!(partition.get_message_count(), 10);
        
        // Truncate to offset 5
        partition.truncate(5).unwrap();
        
        assert_eq!(partition.get_message_count(), 5);
        assert_eq!(partition.get_latest_offset(), 5);
        
        // Verify remaining messages
        let messages = partition.read(0, 10).unwrap();
        assert_eq!(messages.len(), 5);
        for i in 0..5 {
            assert_eq!(messages[i].value, format!("msg{}", i).into_bytes());
        }
        
        // Try invalid truncate
        assert!(partition.truncate(10).is_err());
    }
}