use filtering_message_bus::MatchTopic;
use filtering_message_bus::MessageBus;
use std::time::Duration;
use tokio::time::{sleep, timeout};

#[derive(Clone, Debug, PartialEq)]
struct TestTopic(String);

#[derive(Clone, Debug, PartialEq)]
struct TestMessage(String);

impl AsRef<str> for TestTopic {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[tokio::test]
async fn test_full_message_flow() {
    let bus = MessageBus::<TestTopic, TestMessage>::new();

    let mut sub1 = bus
        .subscribe_named(
            "subscriber1".to_string(),
            MatchTopic::new("news".to_string()),
        )
        .await
        .unwrap();

    let mut sub2 = bus
        .subscribe_named(
            "subscriber2".to_string(),
            MatchTopic::new("alerts".to_string()),
        )
        .await
        .unwrap();

    sleep(Duration::from_millis(10)).await;

    // Send messages
    bus.send(
        TestTopic("news".to_string()),
        TestMessage("Breaking news!".to_string()),
    )
    .await
    .unwrap();

    bus.send(
        TestTopic("alerts".to_string()),
        TestMessage("System alert!".to_string()),
    )
    .await
    .unwrap();

    sleep(Duration::from_millis(10)).await;

    // Verify delivery
    let news_msg = timeout(Duration::from_millis(100), sub1.recv())
        .await
        .unwrap()
        .unwrap();

    let alert_msg = timeout(Duration::from_millis(100), sub2.recv())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(news_msg.0, "Breaking news!");
    assert_eq!(alert_msg.0, "System alert!");

    // Check stats
    let stats = bus.stats().await;
    assert_eq!(stats.messages_sent, 2);
    assert_eq!(stats.messages_delivered, 2);
    assert_eq!(stats.active_subscriptions, 2);
}
