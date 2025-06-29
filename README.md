# Filtering Message Bus

A high-performance, async message bus for Rust with filtering capabilities and named subscriptions.

## Features

- **Async/Await Support**: Built on Tokio for high-performance async operations
- **Flexible Filtering**: Custom filters for message routing
- **Named Subscriptions**: Easy debugging with named subscribers
- **Bidirectional Communication**: Subscriptions can both send and receive messages
- **Queue Management**: Handles full queues gracefully without dropping subscriptions
- **Statistics**: Built-in metrics for monitoring
- **Graceful Shutdown**: Clean resource management

## Key Improvements

### 1. Proper Error Handling
- `try_send()` now returns `BusError::ChannelFull` for full queues and `BusError::ChannelClosed` for closed channels
- Clear distinction between different error types

### 2. Queue Full Behavior
- When a subscription's queue is full, the message is dropped but the subscription remains active
- Logs warnings for debugging slow subscribers
- Only removes subscriptions when they are actually closed

### 3. Named Subscriptions
- Every subscription has a name for easier debugging
- Logs include subscription names to identify problematic subscribers
- Automatic name generation or custom names

### 4. Simplified Cleanup
- No separate cleanup tasks needed
- Unsubscription handled directly in `Drop` implementation
- More efficient resource management

## Usage

```rust
use filtering_message_bus::{MessageBus, Filter};

#[derive(Clone, Debug)]
struct Topic {
    category: String,
}

#[derive(Clone, Debug)]
struct Message {
    content: String,
    priority: u8,
}

struct CategoryFilter {
    category: String,
}

impl Filter<Topic, Message> for CategoryFilter {
    fn matches(&self, topic: &Topic, _message: &Message) -> bool {
        topic.category == self.category
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create message bus
    let bus = MessageBus::new();
    
    // Create named subscription
    let mut news_sub = bus.subscribe_named(
        "news-processor".to_string(),
        CategoryFilter { category: "news".to_string() }
    ).await?;
    
    // Spawn task to handle messages
    tokio::spawn(async move {
        while let Some(msg) = news_sub.recv().await {
            println!("Received: {}", msg.content);
            
            // Subscription can also send messages
            let response = Message {
                content: "Processed".to_string(),
                priority: 5,
            };
            let _ = news_sub.send(
                Topic { category: "responses".to_string() },
                response
            ).await;
        }
    });
    
    // Send messages
    bus.send(
        Topic { category: "news".to_string() },
        Message { content: "Breaking news!".to_string(), priority: 9 }
    ).await?;
    
    // Get statistics
    let stats = bus.stats().await;
    println!("Active subscriptions: {}", stats.active_subscriptions);
    println!("Messages sent: {}", stats.messages_sent);
    println!("Messages delivered: {}", stats.messages_delivered);
    println!("Messages dropped: {}", stats.messages_dropped);
    
    Ok(())
}
```

## Error Handling

```rust
// Handle different send errors
match subscription.try_send(topic, message) {
    Ok(_) => println!("Message sent successfully"),
    Err(BusError::ChannelFull) => println!("Queue is full, try again later"),
    Err(BusError::ChannelClosed) => println!("Bus is closed"),
    Err(e) => println!("Other error: {}", e),
}
```

## Monitoring Slow Subscribers

The bus automatically logs warnings when subscriber queues are full:

```
WARN subscription 'slow-processor' (12345678-1234-1234-1234-123456789abc) queue is full, dropping message
```

This helps identify subscribers that can't keep up with the message rate.

## Testing

Run tests with:
```bash
cargo test
```

Run benchmarks with:
```bash
cargo bench
```

## Performance Characteristics

- **Message Routing**: O(n) where n is the number of subscriptions
- **Memory Usage**: Bounded by queue sizes, no unbounded growth
- **Throughput**: Optimized for high-throughput scenarios with try_send for fast path
- **Latency**: Low latency with direct channel communication

## Architecture

```
┌─────────────┐    ┌──────────────┐    ┌─────────────────┐
│   Sender    │───▶│ Message Bus  │───▶│  Subscription   │
└─────────────┘    │   (Router)   │    │   (Filter +     │
                   └──────────────┘    │    Queue)       │
                          │            └─────────────────┘
                          ▼
                   ┌──────────────┐
                   │ Statistics & │
                   │   Logging    │
                   └──────────────┘
```

The router task handles all message distribution, applying filters and managing queues efficiently.


Let's also add a more comprehensive example showing all the features:

`examples/comprehensive.rs`

