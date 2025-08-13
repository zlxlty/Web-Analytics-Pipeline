use kafka_clone::{broker::BrokerConfig, KafkaBroker};
use kafka_client::{AdminClient, KafkaClientBuilder, ProducerConfig, ConsumerConfig};
use tokio::time::{sleep, Duration};

async fn start_test_broker() -> tokio::task::JoinHandle<()> {
    let config = BrokerConfig {
        host: "127.0.0.1".to_string(),
        port: 19092,
        ..Default::default()
    };
    
    let broker = KafkaBroker::new(config);
    
    tokio::spawn(async move {
        let _ = broker.start().await;
    })
}

#[tokio::test]
async fn test_topic_operations() {
    let _broker = start_test_broker().await;
    sleep(Duration::from_millis(100)).await; // Wait for broker to start
    
    let admin = AdminClient::new("127.0.0.1:19092".to_string());
    
    // Create topic
    admin.create_topic("test-topic".to_string(), 3, 1).await.unwrap();
    
    // List topics
    let topics = admin.list_topics().await.unwrap();
    assert!(topics.contains(&"test-topic".to_string()));
    
    // List partitions
    let partitions = admin.list_partitions("test-topic".to_string()).await.unwrap();
    assert_eq!(partitions.len(), 3);
    assert_eq!(partitions, vec![0, 1, 2]);
    
    // Delete topic
    admin.delete_topic("test-topic".to_string()).await.unwrap();
    
    // Verify deletion
    let topics = admin.list_topics().await.unwrap();
    assert!(!topics.contains(&"test-topic".to_string()));
}

#[tokio::test]
async fn test_produce_and_consume() {
    let _broker = start_test_broker().await;
    sleep(Duration::from_millis(100)).await;
    
    let admin = AdminClient::new("127.0.0.1:19092".to_string());
    admin.create_topic("test-messages".to_string(), 1, 1).await.unwrap();
    
    // Create producer
    let producer = KafkaClientBuilder::new()
        .broker("127.0.0.1:19092")
        .build_producer();
    
    // Send messages
    for i in 0..10 {
        let key = format!("key-{}", i).into_bytes();
        let value = format!("value-{}", i).into_bytes();
        producer.send("test-messages".to_string(), Some(key), value).await.unwrap();
    }
    
    producer.flush().await.unwrap();
    
    // Create consumer
    let consumer = KafkaClientBuilder::new()
        .broker("127.0.0.1:19092")
        .build_consumer("test-group".to_string());
    
    // Subscribe and consume
    consumer.subscribe(vec!["test-messages".to_string()]).await.unwrap();
    sleep(Duration::from_millis(100)).await; // Wait for assignment
    
    let messages = consumer.poll(1000).await.unwrap();
    assert_eq!(messages.len(), 10);
    
    for (i, msg) in messages.iter().enumerate() {
        let expected_key = format!("key-{}", i).into_bytes();
        let expected_value = format!("value-{}", i).into_bytes();
        assert_eq!(msg.key.as_ref().unwrap(), &expected_key);
        assert_eq!(msg.value, expected_value);
    }
    
    // Test offset commit
    consumer.commit().await.unwrap();
    
    // Poll again should return no messages
    let messages = consumer.poll(100).await.unwrap();
    assert_eq!(messages.len(), 0);
    
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn test_consumer_groups() {
    let _broker = start_test_broker().await;
    sleep(Duration::from_millis(100)).await;
    
    let admin = AdminClient::new("127.0.0.1:19092".to_string());
    admin.create_topic("test-groups".to_string(), 4, 1).await.unwrap();
    
    // Create producer
    let producer = KafkaClientBuilder::new()
        .broker("127.0.0.1:19092")
        .build_producer();
    
    // Send 100 messages
    for i in 0..100 {
        let value = format!("message-{}", i).into_bytes();
        producer.send("test-groups".to_string(), None, value).await.unwrap();
    }
    producer.flush().await.unwrap();
    
    // Create two consumers in the same group
    let consumer1 = KafkaClientBuilder::new()
        .broker("127.0.0.1:19092")
        .build_consumer("group-1".to_string());
    
    let consumer2 = KafkaClientBuilder::new()
        .broker("127.0.0.1:19092")
        .build_consumer("group-1".to_string());
    
    // Both subscribe
    consumer1.subscribe(vec!["test-groups".to_string()]).await.unwrap();
    consumer2.subscribe(vec!["test-groups".to_string()]).await.unwrap();
    
    sleep(Duration::from_millis(200)).await; // Wait for rebalance
    
    // Both consumers poll
    let messages1 = consumer1.poll(1000).await.unwrap();
    let messages2 = consumer2.poll(1000).await.unwrap();
    
    // Messages should be distributed between consumers
    assert!(messages1.len() > 0);
    assert!(messages2.len() > 0);
    assert_eq!(messages1.len() + messages2.len(), 100);
    
    consumer1.close().await.unwrap();
    consumer2.close().await.unwrap();
}

#[tokio::test]
async fn test_batch_producer() {
    let _broker = start_test_broker().await;
    sleep(Duration::from_millis(100)).await;
    
    let admin = AdminClient::new("127.0.0.1:19092".to_string());
    admin.create_topic("test-batch".to_string(), 2, 1).await.unwrap();
    
    // Create producer with batching config
    let config = ProducerConfig {
        batch_size: 1024,
        linger_ms: 50,
        ..Default::default()
    };
    
    let producer = KafkaClientBuilder::new()
        .broker("127.0.0.1:19092")
        .build_producer_with_config(config);
    
    // Send many small messages
    for i in 0..50 {
        let value = format!("msg{}", i).into_bytes();
        producer.send("test-batch".to_string(), None, value).await.unwrap();
    }
    
    // Wait for linger time
    sleep(Duration::from_millis(100)).await;
    
    // Verify messages were sent
    let consumer = KafkaClientBuilder::new()
        .broker("127.0.0.1:19092")
        .build_consumer("batch-test".to_string());
    
    consumer.subscribe(vec!["test-batch".to_string()]).await.unwrap();
    sleep(Duration::from_millis(100)).await;
    
    let messages = consumer.poll(1000).await.unwrap();
    assert_eq!(messages.len(), 50);
    
    consumer.close().await.unwrap();
}