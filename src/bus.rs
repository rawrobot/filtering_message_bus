//! Core message bus implementation

use crate::{BusError, Filter, Subscription, SubscriptionId};
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

/// Internal commands for subscription management
pub enum SubscriptionCommand<T, M> {
    Add(
        SubscriptionId,
        String,
        Box<dyn Filter<T, M>>,
        mpsc::Sender<M>,
    ),
    Remove(SubscriptionId),
    Shutdown,
}

/// Statistics about the message bus
#[derive(Debug, Clone, Default)]
pub struct BusStats {
    pub active_subscriptions: usize,
    pub messages_sent: u64,
    pub messages_delivered: u64,
    pub messages_dropped: u64,
}

/// Type alias for the subscription storage map
type SubscriptionMap<T, M> =
    HashMap<SubscriptionId, (String, Box<dyn Filter<T, M>>, mpsc::Sender<M>)>;

/// A generic filtering message bus
pub struct MessageBus<T, M> {
    msg_tx: mpsc::Sender<(T, M)>,
    sub_tx: mpsc::Sender<SubscriptionCommand<T, M>>,
    router_handle: JoinHandle<()>,
    stats: Arc<RwLock<BusStats>>,
    is_shutdown: Arc<RwLock<bool>>,
}

impl<T, M> MessageBus<T, M>
where
    T: Send + Sync + Clone + Debug + 'static,
    M: Send + Sync + Clone + Debug + 'static,
{
    /// Create a new message bus with default buffer sizes
    pub fn new() -> Self {
        Self::with_capacity(100, 100)
    }

    /// Create a new message bus with specified buffer sizes
    pub fn with_capacity(msg_buffer: usize, sub_buffer: usize) -> Self {
        let (msg_tx, msg_rx) = mpsc::channel(msg_buffer);
        let (sub_tx, sub_rx) = mpsc::channel(sub_buffer);
        let stats = Arc::new(RwLock::new(BusStats::default()));
        let is_shutdown = Arc::new(RwLock::new(false));

        let router_handle = tokio::spawn(Self::router_task(
            msg_rx,
            sub_rx,
            stats.clone(),
            is_shutdown.clone(),
        ));

        Self {
            msg_tx,
            sub_tx,
            router_handle,
            stats,
            is_shutdown,
        }
    }

    /// The main router task that handles message distribution
    async fn router_task(
        mut msg_rx: mpsc::Receiver<(T, M)>,
        mut sub_rx: mpsc::Receiver<SubscriptionCommand<T, M>>,
        stats: Arc<RwLock<BusStats>>,
        is_shutdown: Arc<RwLock<bool>>,
    ) {
        let mut subscriptions: SubscriptionMap<T, M> = HashMap::new();

        loop {
            tokio::select! {
                Some((topic, msg)) = msg_rx.recv() => {
                    // Update stats
                    {
                        let mut stats = stats.write().await;
                        stats.messages_sent += 1;
                    }

                    // Route message to matching subscribers
                    let mut closed_subscribers = Vec::new();
                    let mut delivered_count = 0;
                    let mut dropped_count = 0;

                    for (id, (name, filter, sender)) in &subscriptions {
                        if filter.matches(&topic, &msg) {
                            match sender.try_send(msg.clone()) {
                                Ok(_) => {
                                    delivered_count += 1;
                                    debug!("Message delivered to subscription '{}' ({})", name, id);
                                }
                                Err(mpsc::error::TrySendError::Full(_)) => {
                                    // Queue is full - log error and drop message, but keep subscription
                                    warn!("Subscription '{}' ({}) queue is full, dropping message", name, id);
                                    dropped_count += 1;
                                }
                                Err(mpsc::error::TrySendError::Closed(_)) => {
                                    // Subscriber is closed - mark for removal
                                    debug!("Subscription '{}' ({}) is closed, marking for removal", name, id);
                                    closed_subscribers.push(*id);
                                }
                            }
                        }
                    }

                    // Only remove closed subscribers, not full ones
                    for id in closed_subscribers {
                        if let Some((name, _, _)) = subscriptions.remove(&id) {
                            debug!("Removed closed subscription '{}' ({})", name, id);
                        }
                    }

                    // Update delivery stats
                    {
                        let mut stats = stats.write().await;
                        stats.messages_delivered += delivered_count;
                        stats.messages_dropped += dropped_count;
                        stats.active_subscriptions = subscriptions.len();
                    }
                }
                Some(cmd) = sub_rx.recv() => {
                    match cmd {
                        SubscriptionCommand::Add(id, name, filter, sender) => {
                            debug!("Adding subscription '{}' ({})", name, id);
                            subscriptions.insert(id, (name, filter, sender));
                            let mut stats = stats.write().await;
                            stats.active_subscriptions = subscriptions.len();
                        }
                        SubscriptionCommand::Remove(id) => {
                            if let Some((name, _, _)) = subscriptions.remove(&id) {
                                debug!("Removing subscription '{}' ({})", name, id);
                            }
                            let mut stats = stats.write().await;
                            stats.active_subscriptions = subscriptions.len();
                        }
                        SubscriptionCommand::Shutdown => {
                            debug!("Shutting down message bus router");
                            break;
                        }
                    }
                }
                else => {
                    // All channels closed, terminate gracefully
                    debug!("All channels closed, terminating router");
                    break;
                }
            }
        }

        // Mark as shutdown
        *is_shutdown.write().await = true;
    }

    /// Send a message to the bus
    pub async fn send(&self, topic: T, message: M) -> Result<(), BusError> {
        if *self.is_shutdown.read().await {
            return Err(BusError::BusShutdown);
        }

        self.msg_tx
            .send((topic, message))
            .await
            .map_err(|send_error| {
                let (failed_topic, failed_message) = send_error.0;
                BusError::ChannelClosed(format!(
                    "message bus - failed to send topic: {:?}, message: {:?}",
                    failed_topic, failed_message
                ))
            })
    }

    /// Subscribe to messages with a filter and a name
    pub async fn subscribe_named<F>(
        &self,
        name: String,
        filter: F,
    ) -> Result<Subscription<T, M>, BusError>
    where
        F: Filter<T, M> + 'static,
    {
        if *self.is_shutdown.read().await {
            return Err(BusError::BusShutdown);
        }

        let id = uuid::Uuid::new_v4();
        let (msg_tx, msg_rx) = mpsc::channel(100);

        // Send subscription to router
        self.sub_tx
            .send(SubscriptionCommand::Add(
                id,
                name.clone(),
                Box::new(filter),
                msg_tx,
            ))
            .await
            .map_err(|_| {
                BusError::SubscriptionFailed(format!("{} - failed to register subscription", name))
            })?;

        Ok(Subscription::new(
            id,
            name,
            msg_rx,
            self.msg_tx.clone(),
            self.sub_tx.clone(),
        ))
    }

    /// Subscribe to messages with a filter (generates automatic name)
    pub async fn subscribe<F>(&self, filter: F) -> Result<Subscription<T, M>, BusError>
    where
        F: Filter<T, M> + 'static,
    {
        let id = uuid::Uuid::new_v4();
        let name = format!("sub-{}", id.simple());
        self.subscribe_named(name, filter).await
    }

    /// Get current bus statistics
    pub async fn stats(&self) -> BusStats {
        self.stats.read().await.clone()
    }

    /// Check if the bus has been shut down
    pub async fn is_shutdown(&self) -> bool {
        *self.is_shutdown.read().await
    }

    /// Gracefully shutdown the message bus
    pub async fn shutdown(&self) -> Result<(), BusError> {
        // Mark as shutting down first
        *self.is_shutdown.write().await = true;

        // Send shutdown command
        let _ = self.sub_tx.send(SubscriptionCommand::Shutdown).await;

        Ok(())
    }

    /// Wait for the router task to complete (consumes the bus)
    pub async fn join(self) -> Result<(), BusError> {
        // Wait for router task to complete
        let _ = self.router_handle.await;
        Ok(())
    }
}

impl<T, M> Default for MessageBus<T, M>
where
    T: Send + Sync + Clone + Debug + 'static,
    M: Send + Sync + Clone + Debug + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::MatchTopic;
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
    async fn test_basic_send_receive() {
        let bus = MessageBus::new();
        let mut sub = bus
            .subscribe_named("test".to_string(), MatchTopic::new("hello".to_string()))
            .await
            .unwrap();

        // Give router time to register
        sleep(Duration::from_millis(10)).await;

        bus.send(
            TestTopic("hello".to_string()),
            TestMessage("world".to_string()),
        )
        .await
        .unwrap();

        sleep(Duration::from_millis(10)).await;

        let msg = timeout(Duration::from_millis(100), sub.recv())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(msg.0, "world");
    }

    #[tokio::test]
    async fn test_multiple_subscribers() {
        let bus = MessageBus::new();
        let mut sub1 = bus
            .subscribe_named("sub1".to_string(), MatchTopic::new("broadcast".to_string()))
            .await
            .unwrap();
        let mut sub2 = bus
            .subscribe_named("sub2".to_string(), MatchTopic::new("broadcast".to_string()))
            .await
            .unwrap();

        sleep(Duration::from_millis(10)).await;

        bus.send(
            TestTopic("broadcast".to_string()),
            TestMessage("hello".to_string()),
        )
        .await
        .unwrap();

        sleep(Duration::from_millis(10)).await;

        let msg1 = timeout(Duration::from_millis(100), sub1.recv())
            .await
            .unwrap()
            .unwrap();
        let msg2 = timeout(Duration::from_millis(100), sub2.recv())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(msg1.0, "hello");
        assert_eq!(msg2.0, "hello");
    }

    #[tokio::test]
    async fn test_filtering() {
        let bus = MessageBus::new();
        let mut sub1 = bus
            .subscribe_named("sub1".to_string(), MatchTopic::new("topic1".to_string()))
            .await
            .unwrap();
        let mut sub2 = bus
            .subscribe_named("sub2".to_string(), MatchTopic::new("topic2".to_string()))
            .await
            .unwrap();

        sleep(Duration::from_millis(10)).await;

        bus.send(
            TestTopic("topic1".to_string()),
            TestMessage("message1".to_string()),
        )
        .await
        .unwrap();
        bus.send(
            TestTopic("topic2".to_string()),
            TestMessage("message2".to_string()),
        )
        .await
        .unwrap();

        sleep(Duration::from_millis(10)).await;

        let msg1 = timeout(Duration::from_millis(100), sub1.recv())
            .await
            .unwrap()
            .unwrap();
        let msg2 = timeout(Duration::from_millis(100), sub2.recv())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(msg1.0, "message1");
        assert_eq!(msg2.0, "message2");

        // sub1 should not receive topic2 messages
        assert!(
            timeout(Duration::from_millis(50), sub1.recv())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_subscription_send() {
        let bus = MessageBus::new();
        let sub1 = bus
            .subscribe_named("sender".to_string(), MatchTopic::new("receive".to_string()))
            .await
            .unwrap();
        let mut sub2 = bus
            .subscribe_named("receiver".to_string(), MatchTopic::new("send".to_string()))
            .await
            .unwrap();

        sleep(Duration::from_millis(10)).await;

        sub1.send(
            TestTopic("send".to_string()),
            TestMessage("from-sub1".to_string()),
        )
        .await
        .unwrap();

        sleep(Duration::from_millis(10)).await;

        let msg = timeout(Duration::from_millis(100), sub2.recv())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(msg.0, "from-sub1");
    }

    #[tokio::test]
    async fn test_unsubscribe() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();
        let mut sub = bus
            .subscribe_named("test".to_string(), MatchTopic::new("hello".to_string()))
            .await
            .unwrap();

        sleep(Duration::from_millis(10)).await;

        let initial_stats = bus.stats().await;
        assert_eq!(initial_stats.active_subscriptions, 1);

        sub.unsubscribe().await.unwrap();

        sleep(Duration::from_millis(20)).await;

        let final_stats = bus.stats().await;
        assert_eq!(final_stats.active_subscriptions, 0);
    }

    #[tokio::test]
    async fn test_statistics() {
        let bus = MessageBus::new();
        let mut sub = bus
            .subscribe_named("test".to_string(), MatchTopic::new("hello".to_string()))
            .await
            .unwrap();

        sleep(Duration::from_millis(10)).await;

        let initial_stats = bus.stats().await;
        assert_eq!(initial_stats.active_subscriptions, 1);
        assert_eq!(initial_stats.messages_sent, 0);
        assert_eq!(initial_stats.messages_delivered, 0);

        // Send a message
        bus.send(
            TestTopic("hello".to_string()),
            TestMessage("world".to_string()),
        )
        .await
        .unwrap();

        sleep(Duration::from_millis(10)).await;

        // Consume the message
        let _msg = timeout(Duration::from_millis(100), sub.recv())
            .await
            .unwrap()
            .unwrap();

        let final_stats = bus.stats().await;
        assert_eq!(final_stats.active_subscriptions, 1);
        assert_eq!(final_stats.messages_sent, 1);
        assert_eq!(final_stats.messages_delivered, 1);
        assert_eq!(final_stats.messages_dropped, 0);
    }

    #[tokio::test]
    async fn test_shutdown() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();

        assert!(!bus.is_shutdown().await);

        bus.shutdown().await.unwrap();

        // Give some time for shutdown to complete
        sleep(Duration::from_millis(10)).await;

        assert!(bus.is_shutdown().await);
    }

    #[tokio::test]
    async fn test_send_after_shutdown() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();

        bus.shutdown().await.unwrap();

        let result = bus
            .send(
                TestTopic("test".to_string()),
                TestMessage("msg".to_string()),
            )
            .await;
        assert!(matches!(result, Err(BusError::BusShutdown)));
    }

    #[tokio::test]
    async fn test_subscribe_after_shutdown() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();

        bus.shutdown().await.unwrap();

        let result = bus
            .subscribe_named("test".to_string(), MatchTopic::new("hello".to_string()))
            .await;
        assert!(matches!(result, Err(BusError::BusShutdown)));
    }

    #[tokio::test]
    async fn test_join_after_shutdown() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();

        bus.shutdown().await.unwrap();

        // Now we can join (which consumes the bus)
        bus.join().await.unwrap();
    }

    #[tokio::test]
    async fn test_auto_generated_subscription_names() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();

        let sub1 = bus
            .subscribe(MatchTopic::new("test".to_string()))
            .await
            .unwrap();
        let sub2 = bus
            .subscribe(MatchTopic::new("test".to_string()))
            .await
            .unwrap();

        // Names should be different
        assert_ne!(sub1.name(), sub2.name());

        // Names should start with "sub-"
        assert!(sub1.name().starts_with("sub-"));
        assert!(sub2.name().starts_with("sub-"));
    }

    #[tokio::test]
    async fn test_message_filtering_no_match() {
        let bus = MessageBus::new();
        let mut sub = bus
            .subscribe_named("test".to_string(), MatchTopic::new("specific".to_string()))
            .await
            .unwrap();

        sleep(Duration::from_millis(10)).await;

        // Send message that doesn't match filter
        bus.send(
            TestTopic("different".to_string()),
            TestMessage("world".to_string()),
        )
        .await
        .unwrap();

        sleep(Duration::from_millis(10)).await;

        // Should timeout since message doesn't match
        let result = timeout(Duration::from_millis(50), sub.recv()).await;
        assert!(result.is_err());

        let stats = bus.stats().await;
        assert_eq!(stats.messages_sent, 1);
        assert_eq!(stats.messages_delivered, 0); // No delivery because no match
    }

    #[tokio::test]
    async fn test_subscription_drop_cleanup() {
        let bus = MessageBus::new();

        {
            let _sub = bus
                .subscribe_named("test".to_string(), MatchTopic::new("hello".to_string()))
                .await
                .unwrap();

            sleep(Duration::from_millis(10)).await;

            let stats = bus.stats().await;
            assert_eq!(stats.active_subscriptions, 1);
        } // subscription dropped here

        sleep(Duration::from_millis(20)).await;

        // Send a message to trigger cleanup of closed subscription
        bus.send(
            TestTopic("hello".to_string()),
            TestMessage("cleanup".to_string()),
        )
        .await
        .unwrap();

        sleep(Duration::from_millis(10)).await;

        let stats = bus.stats().await;
        assert_eq!(stats.active_subscriptions, 0);
    }
}
