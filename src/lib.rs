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
//! struct SimpleFilter;
//! 
//! impl Filter<Topic, Message> for SimpleFilter {
//!     fn matches(&self, topic: &Topic, _message: &Message) -> bool {
//!         topic.0 == "test"
//!     }
//! }
//! 
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let bus = MessageBus::new();
//!     
//!     let mut subscription = bus.subscribe_named(
//!         "test-subscriber".to_string(),
//!         SimpleFilter
//!     ).await?;
//!     
//!     // Send a message
//!     bus.send(Topic("test".to_string()), Message("Hello!".to_string())).await?;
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
//! The library provides detailed error types for different failure scenarios:
//! 
//! ```rust
//! use filtering_message_bus::BusError;
//! 
//! match subscription.try_send(topic, message) {
//!     Ok(_) => println!("Message sent successfully"),
//!     Err(BusError::ChannelFull) => println!("Queue is full, try again later"),
//!     Err(BusError::ChannelClosed) => println!("Bus is closed"),
//!     Err(e) => println!("Other error: {}", e),
//! }
//! ```

pub mod bus;
pub mod error;
pub mod filter;
pub mod subscription;

// Re-export main types for convenience
pub use bus::{BusStats, MessageBus};
pub use error::BusError;
pub use filter::{Filter, MatchTopic, ClosureFilter};
pub use subscription::Subscription;

/// Type alias for subscription IDs
pub type SubscriptionId = uuid::Uuid;

