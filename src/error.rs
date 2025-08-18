//! Error types for the message bus

use thiserror::Error;

/// Errors that can occur when using the message bus
#[derive(Error, Debug, Clone, PartialEq)]
pub enum BusError {
    /// The message bus has been shut down
    #[error("Message bus has been shut down")]
    BusShutdown,

    /// A channel has been closed unexpectedly
    #[error("Channel has been closed for subscription '{0}'")]
    ChannelClosed(String),

    /// A channel is full and cannot accept more messages
    #[error("Channel is full for subscription '{0}'")]
    ChannelFull(String),

    /// The router task has died unexpectedly
    #[error("Router task has died unexpectedly")]
    RouterTaskDied,

    /// Failed to subscribe to the bus
    #[error("Failed to create subscription '{0}'")]
    SubscriptionFailed(String),

    /// Failed to unsubscribe from the bus
    #[error("Failed to unsubscribe '{0}'")]
    UnsubscribeFailed(String),

    /// Subscription is inactive
    #[error("Subscription '{0}' is inactive")]
    SubscriptionInactive(String),

    /// No message available for non-blocking receive
    #[error("No message available for subscription '{0}'")]
    NoMessageAvailable(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_display() {
        assert_eq!(
            BusError::BusShutdown.to_string(),
            "Message bus has been shut down"
        );
        assert_eq!(
            BusError::ChannelClosed("test".to_string()).to_string(),
            "Channel has been closed for subscription 'test'"
        );
        assert_eq!(
            BusError::ChannelFull("test".to_string()).to_string(),
            "Channel is full for subscription 'test'"
        );
        assert_eq!(
            BusError::RouterTaskDied.to_string(),
            "Router task has died unexpectedly"
        );
        assert_eq!(
            BusError::SubscriptionFailed("test".to_string()).to_string(),
            "Failed to create subscription 'test'"
        );
        assert_eq!(
            BusError::UnsubscribeFailed("test".to_string()).to_string(),
            "Failed to unsubscribe 'test'"
        );
        assert_eq!(
            BusError::SubscriptionInactive("test".to_string()).to_string(),
            "Subscription 'test' is inactive"
        );
        assert_eq!(
            BusError::NoMessageAvailable("test".to_string()).to_string(),
            "No message available for subscription 'test'"
        );
    }

    #[test]
    fn test_error_debug() {
        let error = BusError::BusShutdown;
        assert!(format!("{:?}", error).contains("BusShutdown"));

        let error_with_sub = BusError::ChannelClosed("test".to_string());
        let debug_str = format!("{:?}", error_with_sub);
        assert!(debug_str.contains("ChannelClosed"));
        assert!(debug_str.contains("test"));
    }

    #[test]
    fn test_error_clone() {
        let error1 = BusError::ChannelClosed("test".to_string());
        let error2 = error1.clone();
        assert_eq!(error1, error2);

        let error3 = BusError::BusShutdown;
        let error4 = error3.clone();
        assert_eq!(error3, error4);
    }

    #[test]
    fn test_error_partial_eq() {
        assert_eq!(BusError::BusShutdown, BusError::BusShutdown);
        assert_ne!(
            BusError::BusShutdown,
            BusError::ChannelClosed("test".to_string())
        );
        assert_eq!(
            BusError::ChannelClosed("test".to_string()),
            BusError::ChannelClosed("test".to_string())
        );
        assert_ne!(
            BusError::ChannelClosed("test1".to_string()),
            BusError::ChannelClosed("test2".to_string())
        );
        assert_ne!(
            BusError::ChannelFull("test".to_string()),
            BusError::ChannelClosed("test".to_string())
        );
    }

    #[test]
    fn test_all_error_variants() {
        let errors = vec![
            BusError::BusShutdown,
            BusError::ChannelClosed("test".to_string()),
            BusError::ChannelFull("test".to_string()),
            BusError::RouterTaskDied,
            BusError::SubscriptionFailed("test".to_string()),
            BusError::UnsubscribeFailed("test".to_string()),
            BusError::SubscriptionInactive("test".to_string()),
            BusError::NoMessageAvailable("test".to_string()),
        ];

        for error in errors {
            // Each error should have a non-empty display message
            assert!(!error.to_string().is_empty());

            // Each error should be cloneable
            let cloned = error.clone();
            assert_eq!(error, cloned);

            // Each error should have a debug representation
            assert!(!format!("{:?}", error).is_empty());
        }
    }

    #[test]
    fn test_subscription_name_in_errors() {
        let subscription_name = "my-special-subscription";

        let errors_with_subscription = vec![
            BusError::ChannelClosed(subscription_name.to_string()),
            BusError::ChannelFull(subscription_name.to_string()),
            BusError::SubscriptionFailed(subscription_name.to_string()),
            BusError::UnsubscribeFailed(subscription_name.to_string()),
            BusError::SubscriptionInactive(subscription_name.to_string()),
            BusError::NoMessageAvailable(subscription_name.to_string()),
        ];

        for error in errors_with_subscription {
            let error_message = error.to_string();
            assert!(
                error_message.contains(subscription_name),
                "Error message '{}' should contain subscription name '{}'",
                error_message,
                subscription_name
            );
        }
    }
}
