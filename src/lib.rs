//! # Filtering Message Bus
//!
//! A high-performance, async message bus for Rust with filtering capabilities.
//!
//! ## Features
//!
//! - **Async/Await Support**: Built on Tokio for high-performance async operations
//! - **Flexible Filtering**: Custom filters for message routing
//! - **Named Subscriptions**: Easy debugging with named subscribers
//! - **Bidirectional Communication**: Subscriptions can both send and receive messages
//! - **Queue Management**: Handles full queues gracefully without dropping subscriptions
//! - **Statistics**: Built-in metrics for monitoring
//! - **Graceful Shutdown**: Clean resource management
//!
//! ## Quick Start
//!
//! ```rust
//! use filtering_message_bus::{MessageBus, Filter};
//!
//! #[derive(Clone, Debug)]
//! struct Topic(String);
//!
//! #[derive(Clone, Debug)]
//! struct Message(String);
//!
//! const TOPIC: &str = "test";
//!
//! struct SimpleFilter;
//!
//! impl Filter<Topic, Message> for SimpleFilter {
//!     fn matches(&self, topic: &Topic, _message: &Message) -> bool {
//!         topic.0 ==  TOPIC
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let bus = MessageBus::new();
//!     
//!     let mut subscription = bus.subscribe_named(
//!          TOPIC.to_string(),
//!         SimpleFilter
//!     ).await?;
//!     
//!     // Send a message that matches the filter
//!     bus.send(Topic( TOPIC.to_string()), Message("Hello!".to_string())).await?;
//!     
//!     // Receive the message
//!     if let Some(msg) = subscription.recv().await {
//!         println!("Received: {:?}", msg);
//!     }
//!     
//!     Ok(())
//! }
//! ```
//!
//! ## Error Handling
//!
//! The library provides detailed error types for different failure scenarios.
//! Here's a comprehensive example showing how to handle various error conditions:
//!
//! ```rust
//! use filtering_message_bus::{MessageBus, Filter, BusError};
//! use std::time::Duration;
//! use tokio::time::timeout;
//!
//! #[derive(Clone, Debug)]
//! struct Topic(String);
//!
//! #[derive(Clone, Debug)]
//! struct Message(String);
//!
//! struct SimpleFilter;
//!
//! impl Filter<Topic, Message> for SimpleFilter {
//!     fn matches(&self, _topic: &Topic, _message: &Message) -> bool {
//!         true
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let bus = MessageBus::new();
//!     
//!     // Handle subscription errors
//!     let mut subscription = match bus.subscribe_named(
//!         "my-subscriber".to_string(),
//!         SimpleFilter
//!     ).await {
//!         Ok(sub) => sub,
//!         Err(BusError::BusShutdown) => {
//!             eprintln!("Cannot subscribe: bus is shut down");
//!             return Ok(());
//!         }
//!         Err(BusError::SubscriptionFailed(name)) => {
//!             eprintln!("Failed to create subscription '{}': registration failed", name);
//!             return Ok(());
//!         }
//!         Err(e) => {
//!             eprintln!("Unexpected subscription error: {}", e);
//!             return Err(e.into());
//!         }
//!     };
//!     
//!     // Handle sending errors (async)
//!     match bus.send(Topic("test".to_string()), Message("Hello!".to_string())).await {
//!         Ok(_) => println!("Message sent successfully"),
//!         Err(BusError::BusShutdown) => {
//!             eprintln!("Cannot send: bus is shut down");
//!         }
//!         Err(BusError::ChannelClosed(details)) => {
//!             eprintln!("Cannot send: message bus channel closed - {}", details);
//!         }
//!         Err(e) => {
//!             eprintln!("Failed to send message: {}", e);
//!         }
//!     }
//!     
//!     // Handle sending errors (non-blocking)
//!     match subscription.try_send(Topic("response".to_string()), Message("ACK".to_string())) {
//!         Ok(_) => println!("Response sent successfully"),
//!         Err(BusError::SubscriptionInactive(name)) => {
//!             eprintln!("Cannot send from '{}': subscription is inactive", name);
//!         }
//!         Err(BusError::ChannelFull(name)) => {
//!             eprintln!("Cannot send from '{}': queue is full, try again later", name);
//!             // Could implement retry logic here
//!         }
//!         Err(BusError::ChannelClosed(name)) => {
//!             eprintln!("Cannot send from '{}': channel is closed", name);
//!         }
//!         Err(e) => {
//!             eprintln!("Unexpected send error: {}", e);
//!         }
//!     }
//!     
//!     // Handle receiving errors (non-blocking)
//!     match subscription.try_recv() {
//!         Ok(msg) => println!("Received message: {:?}", msg),
//!         Err(BusError::NoMessageAvailable(name)) => {
//!             println!("No messages available for '{}'", name);
//!         }
//!         Err(BusError::SubscriptionInactive(name)) => {
//!             eprintln!("Cannot receive from '{}': subscription is inactive", name);
//!         }
//!         Err(BusError::ChannelClosed(name)) => {
//!             eprintln!("Cannot receive from '{}': channel is closed", name);
//!         }
//!         Err(e) => {
//!             eprintln!("Unexpected receive error: {}", e);
//!         }
//!     }
//!     
//!     // Handle receiving with timeout
//!     match timeout(Duration::from_millis(100), subscription.recv()).await {
//!         Ok(Some(msg)) => println!("Received within timeout: {:?}", msg),
//!         Ok(None) => println!("Subscription closed gracefully"),
//!         Err(_) => println!("No message received within timeout"),
//!     }
//!     
//!     // Handle unsubscribe errors
//!     match subscription.unsubscribe().await {
//!         Ok(_) => println!("Successfully unsubscribed"),
//!         Err(BusError::SubscriptionInactive(name)) => {
//!             println!("Subscription '{}' was already inactive", name);
//!         }
//!         Err(BusError::ChannelClosed(name)) => {
//!             println!("Cannot unsubscribe '{}': bus channel closed", name);
//!         }
//!         Err(e) => {
//!             eprintln!("Failed to unsubscribe: {}", e);
//!         }
//!     }
//!     
//!     // Handle shutdown errors
//!     match bus.shutdown().await {
//!         Ok(_) => println!("Bus shut down successfully"),
//!         Err(e) => eprintln!("Error during shutdown: {}", e),
//!     }
//!     
//!     Ok(())
//! }
//! ```
//!
//! ## Error Types
//!
//! The `BusError` enum covers these scenarios:
//!
//! - `BusShutdown`: Operations attempted on a shut-down bus
//! - `SubscriptionFailed(String)`: Failed to create or register a subscription
//! - `SubscriptionInactive(String)`: Operations on an inactive subscription
//! - `ChannelFull(String)`: Non-blocking operations when queues are full
//! - `ChannelClosed(String)`: Operations on closed channels
//! - `NoMessageAvailable(String)`: Non-blocking receive when no messages are available

pub mod bus;
pub mod error;
pub mod filter;
pub mod subscription;

// Re-export main types for convenience
pub use bus::{BusStats, MessageBus};
pub use error::BusError;
pub use filter::{ClosureFilter, Filter, MatchTopic};
pub use subscription::Subscription;

/// Type alias for subscription IDs
pub type SubscriptionId = uuid::Uuid;
