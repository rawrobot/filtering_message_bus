//! Subscription management for the message bus

use crate::bus::SubscriptionCommand;
use crate::{BusError, SubscriptionId};
use tokio::sync::mpsc;

/// A subscription to messages from the bus
pub struct Subscription<T, M>
where
    T: Send + Sync + Clone + 'static,
    M: Send + Sync + Clone + 'static,
{
    id: SubscriptionId,
    name: String,
    receiver: mpsc::Receiver<M>,
    bus_sender: mpsc::Sender<(T, M)>,
    sub_sender: mpsc::Sender<SubscriptionCommand<T, M>>,
    is_active: bool,
}

impl<T, M> Subscription<T, M>
where
    T: Send + Sync + Clone + 'static,
    M: Send + Sync + Clone + 'static,
{
    /// Create a new subscription
    pub(crate) fn new(
        id: SubscriptionId,
        name: String,
        receiver: mpsc::Receiver<M>,
        bus_sender: mpsc::Sender<(T, M)>,
        sub_sender: mpsc::Sender<SubscriptionCommand<T, M>>,
    ) -> Self {
        Self {
            id,
            name,
            receiver,
            bus_sender,
            sub_sender,
            is_active: true,
        }
    }

    /// Get the subscription ID
    pub fn id(&self) -> SubscriptionId {
        self.id
    }

    /// Get the subscription name
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Check if the subscription is still active
    pub fn is_active(&self) -> bool {
        self.is_active
    }

    /// Receive a message from the subscription
    pub async fn recv(&mut self) -> Option<M> {
        if !self.is_active {
            return None;
        }
        self.receiver.recv().await
    }

    /// Try to receive a message without blocking
    pub fn try_recv(&mut self) -> Result<M, BusError> {
        if !self.is_active {
            return Err(BusError::SubscriptionInactive(self.name.clone()));
        }

        match self.receiver.try_recv() {
            Ok(msg) => Ok(msg),
            Err(mpsc::error::TryRecvError::Empty) => {
                Err(BusError::NoMessageAvailable(self.name.clone()))
            }
            Err(mpsc::error::TryRecvError::Disconnected) => {
                Err(BusError::ChannelClosed(self.name.clone()))
            }
        }
    }

    /// Send a message through the bus
    pub async fn send(&self, topic: T, message: M) -> Result<(), BusError> {
        if !self.is_active {
            return Err(BusError::SubscriptionInactive(self.name.clone()));
        }

        match self.bus_sender.send((topic, message)).await {
            Ok(_) => Ok(()),
            Err(mpsc::error::SendError(_)) => Err(BusError::ChannelClosed(self.name.clone())),
        }
    }

    /// Try to send a message without blocking
    pub fn try_send(&self, topic: T, message: M) -> Result<(), BusError> {
        if !self.is_active {
            return Err(BusError::SubscriptionInactive(self.name.clone()));
        }

        match self.bus_sender.try_send((topic, message)) {
            Ok(_) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                Err(BusError::ChannelFull(self.name.clone()))
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(BusError::ChannelClosed(self.name.clone()))
            }
        }
    }

    /// Unsubscribe from the bus
    pub async fn unsubscribe(&mut self) -> Result<(), BusError> {
        if !self.is_active {
            return Ok(());
        }

        self.is_active = false;

        match self
            .sub_sender
            .send(SubscriptionCommand::Remove(self.id))
            .await
        {
            Ok(_) => {
                // Close the receiver
                self.receiver.close();
                Ok(())
            }
            Err(mpsc::error::SendError(_)) => Err(BusError::UnsubscribeFailed(self.name.clone())),
        }
    }
}

impl<T, M> Drop for Subscription<T, M>
where
    T: Send + Sync + Clone + 'static,
    M: Send + Sync + Clone + 'static,
{
    fn drop(&mut self) {
        if self.is_active {
            // Try to send unsubscribe command, but don't block if it fails
            let _ = self
                .sub_sender
                .try_send(SubscriptionCommand::Remove(self.id));
            self.is_active = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MessageBus;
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
    async fn test_subscription_basic() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();
        let mut sub = bus
            .subscribe_named("test".to_string(), MatchTopic::new("hello".to_string()))
            .await
            .unwrap();

        assert_eq!(sub.name(), "test");
        assert!(sub.is_active());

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
    async fn test_subscription_try_recv() {
        let bus = MessageBus::new();
        let mut sub = bus
            .subscribe_named("test".to_string(), MatchTopic::new("hello".to_string()))
            .await
            .unwrap();

        sleep(Duration::from_millis(10)).await;

        // Should be empty initially
        assert!(matches!(
            sub.try_recv(),
            Err(BusError::NoMessageAvailable { .. })
        ));

        bus.send(
            TestTopic("hello".to_string()),
            TestMessage("world".to_string()),
        )
        .await
        .unwrap();

        sleep(Duration::from_millis(10)).await;

        let msg = sub.try_recv().unwrap();
        assert_eq!(msg.0, "world");
    }

    #[tokio::test]
    async fn test_subscription_try_send() {
        let bus = MessageBus::new();
        let sub = bus
            .subscribe_named("test".to_string(), MatchTopic::new("hello".to_string()))
            .await
            .unwrap();

        let result = sub.try_send(
            TestTopic("test".to_string()),
            TestMessage("msg".to_string()),
        );
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_subscription_unsubscribe() {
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
    async fn test_subscription_inactive_after_unsubscribe() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();
        let mut sub = bus
            .subscribe_named("test".to_string(), MatchTopic::new("hello".to_string()))
            .await
            .unwrap();

        assert!(sub.is_active());

        sub.unsubscribe().await.unwrap();

        assert!(!sub.is_active());
        assert!(sub.recv().await.is_none());
        assert!(matches!(
            sub.try_recv(),
            Err(BusError::SubscriptionInactive { .. })
        ));
    }

    #[tokio::test]
    async fn test_error_messages_contain_subscription_name() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();
        let mut sub = bus
            .subscribe_named(
                "my-test-subscription".to_string(),
                MatchTopic::new("hello".to_string()),
            )
            .await
            .unwrap();

        sub.unsubscribe().await.unwrap();

        // Test that error messages contain the subscription name
        let send_error = sub
            .send(
                TestTopic("test".to_string()),
                TestMessage("msg".to_string()),
            )
            .await;
        assert!(
            matches!(send_error, Err(BusError::SubscriptionInactive (ref subscription )) if subscription == "my-test-subscription")
        );

        let try_send_error = sub.try_send(
            TestTopic("test".to_string()),
            TestMessage("msg".to_string()),
        );
        assert!(
            matches!(try_send_error, Err(BusError::SubscriptionInactive (ref subscription )) if subscription == "my-test-subscription")
        );

        let try_recv_error = sub.try_recv();
        assert!(
            matches!(try_recv_error, Err(BusError::SubscriptionInactive (ref subscription )) if subscription == "my-test-subscription")
        );
    }

    #[tokio::test]
    async fn test_subscription_id_and_name() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();
        let sub = bus
            .subscribe_named(
                "unique-name".to_string(),
                MatchTopic::new("test".to_string()),
            )
            .await
            .unwrap();

        assert_eq!(sub.name(), "unique-name");
    }

    #[tokio::test]
    async fn test_subscription_drop_cleanup() {
        let bus = MessageBus::<TestTopic, TestMessage>::new();

        {
            let _sub = bus
                .subscribe_named("drop-test".to_string(), MatchTopic::new("test".to_string()))
                .await
                .unwrap();

            sleep(Duration::from_millis(10)).await;
            let stats = bus.stats().await;
            assert_eq!(stats.active_subscriptions, 1);
        } // sub is dropped here

        sleep(Duration::from_millis(20)).await;
        let stats = bus.stats().await;
        assert_eq!(stats.active_subscriptions, 0);
    }
}
