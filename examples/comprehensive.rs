//! Comprehensive example showing all message bus features

use filtering_message_bus::{BusError, Filter, MessageBus, filter::ClosureFilter};
use std::{sync::Arc, time::Duration};
use tokio::time::{sleep, timeout};
use tracing::{Level, info, warn};

#[derive(Clone, Debug, PartialEq)]
struct Topic {
    category: String,
    subcategory: Option<String>,
    tags: Vec<String>,
}

#[derive(Debug)]
struct Message {
    id: u64,
    content: String,
    priority: u8,
    sender_id: String,
    timestamp: std::time::SystemTime,
}

// Custom filter that matches multiple criteria
#[derive(Debug)]
struct ComplexFilter {
    categories: Vec<String>,
    min_priority: u8,
    required_tags: Vec<String>,
}

impl Filter<Topic, Arc<Message>> for ComplexFilter {
    fn matches(&self, topic: &Topic, message: &Arc<Message>) -> bool {
        // Check category
        if !self.categories.contains(&topic.category) {
            return false;
        }

        // Check priority
        if message.priority < self.min_priority {
            return false;
        }

        // Check required tags
        for required_tag in &self.required_tags {
            if !topic.tags.contains(required_tag) {
                return false;
            }
        }

        true
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    tracing_subscriber::fmt().with_max_level(Level::INFO).init();

    info!("🚀 Starting comprehensive message bus example");

    // Create message bus with custom buffer sizes
    let bus = Arc::new(MessageBus::with_capacity(1000, 100));
    let bus_copy = bus.clone();

    // 1. Create various types of subscriptions

    // Simple category filter
    let mut news_sub = bus
        .subscribe_named(
            "news-aggregator".to_string(),
            ClosureFilter::new(|topic: &Topic, _: &Arc<Message>| topic.category == "news"),
        )
        .await?;

    // Complex multi-criteria filter
    let mut priority_sub = bus
        .subscribe_named(
            "priority-handler".to_string(),
            ComplexFilter {
                categories: vec!["alerts".to_string(), "emergency".to_string()],
                min_priority: 7,
                required_tags: vec!["urgent".to_string()],
            },
        )
        .await?;

    // Analytics subscriber (receives everything)
    let mut analytics_sub = bus
        .subscribe_named(
            "analytics-engine".to_string(),
            ClosureFilter::new(|_: &Topic, _: &Arc<Message>| true),
        )
        .await?;

    // Channel for signaling the slow task to shutdown
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::mpsc::channel::<()>(1);

    // 2. Spawn subscriber tasks

    // News aggregator - processes news and sends summaries
    let news_task = tokio::spawn(async move {
        info!("📰 News aggregator started");
        let mut news_count = 0;

        while let Some(msg) = news_sub.recv().await {
            news_count += 1;
            info!("📰 Processing news #{}: {}", news_count, msg.content);

            // Every 5th news item, send a summary
            if news_count % 5 == 0 {
                let summary = Arc::new(Message {
                    id: msg.id + 10000,
                    content: format!("News summary: {} items processed", news_count),
                    priority: 5,
                    sender_id: "news-aggregator".to_string(),
                    timestamp: std::time::SystemTime::now(),
                });

                let summary_topic = Topic {
                    category: "summaries".to_string(),
                    subcategory: Some("news".to_string()),
                    tags: vec!["automated".to_string()],
                };

                if let Err(e) = news_sub.send(summary_topic, summary).await {
                    warn!("Failed to send summary: {}", e);
                }
            }
        }
        info!("📰 News aggregator finished");
    });

    // Priority handler - handles urgent messages
    let priority_task = tokio::spawn(async move {
        info!("🚨 Priority handler started");

        while let Some(msg) = priority_sub.recv().await {
            info!("🚨 URGENT: {} (priority: {})", msg.content, msg.priority);

            // Simulate processing time for urgent messages
            sleep(Duration::from_millis(100)).await;
        }
        info!("🚨 Priority handler finished");
    });

    // Analytics engine - collects all messages for analysis
    let analytics_task = tokio::spawn(async move {
        info!("📊 Analytics engine started");
        let mut total_messages = 0;
        let mut priority_sum = 0u64;

        // Use timeout to avoid blocking forever
        while let Ok(Some(msg)) = timeout(Duration::from_secs(10), analytics_sub.recv()).await {
            total_messages += 1;
            priority_sum += msg.priority as u64;

            if total_messages % 10 == 0 {
                let avg_priority = priority_sum as f64 / total_messages as f64;
                info!(
                    "📊 Analytics: {} messages, avg priority: {:.2}",
                    total_messages, avg_priority
                );
            }
        }

        info!(
            "📊 Analytics engine finished with {} messages",
            total_messages
        );
    });

    // Slow processor - with shutdown signaling
    let slow_task = tokio::spawn(async move {
        // Create the subscription inside the task
        let mut slow_sub = match bus
            .subscribe_named(
                "slow-processor".to_string(),
                ClosureFilter::new(|topic: &Topic, _: &Arc<Message>| topic.category == "news"),
            )
            .await
        {
            Ok(sub) => sub,
            Err(e) => {
                warn!("Failed to create slow subscription: {}", e);
                return;
            }
        };

        info!("🐌 Slow processor started");

        loop {
            tokio::select! {
                Some(msg) = slow_sub.recv() => {
                    info!("🐌 Slowly processing: {}", msg.content);
                    // Simulate very slow processing
                    sleep(Duration::from_millis(1000)).await;
                }
                _ = shutdown_rx.recv() => {
                    info!("🐌 Received shutdown signal, unsubscribing...");
                    if let Err(e) = slow_sub.unsubscribe().await {
                        warn!("Failed to unsubscribe: {}", e);
                    } else {
                        info!("🐌 Successfully unsubscribed");
                    }
                    break;
                }
            }
        }
        info!("🐌 Slow processor finished");
    });

    // 3. Send various types of messages
    // Give subscribers time to start
    sleep(Duration::from_millis(100)).await;

    // Send regular news messages
    for i in 1..=10 {
        let msg = Arc::new(Message {
            id: i,
            content: format!("News story #{}: Important event happened", i),
            priority: if i % 3 == 0 { 8 } else { 4 },
            sender_id: "news-reporter".to_string(),
            timestamp: std::time::SystemTime::now(),
        });

        let topic = Topic {
            category: "news".to_string(),
            subcategory: Some("world".to_string()),
            tags: if i % 2 == 0 {
                vec!["breaking".to_string()]
            } else {
                vec![]
            },
        };

        bus_copy.send(topic, msg).await?;
        sleep(Duration::from_millis(50)).await;
    }

    // Send urgent alerts
    for i in 1..=3 {
        let msg = Arc::new(Message {
            id: 100 + i,
            content: format!("ALERT #{}: Critical system issue detected", i),
            priority: 9,
            sender_id: "monitoring-system".to_string(),
            timestamp: std::time::SystemTime::now(),
        });

        let topic = Topic {
            category: "alerts".to_string(),
            subcategory: Some("system".to_string()),
            tags: vec!["urgent".to_string(), "critical".to_string()],
        };

        bus_copy.send(topic, msg).await?;
        sleep(Duration::from_millis(100)).await;
    }

    // Send many messages quickly to test queue full behavior
    info!("📤 Sending rapid messages to test queue behavior...");
    for i in 1..=50 {
        let msg = Arc::new(Message {
            id: 200 + i,
            content: format!("Rapid message #{}", i),
            priority: 2,
            sender_id: "load-tester".to_string(),
            timestamp: std::time::SystemTime::now(),
        });

        let topic = Topic {
            category: "news".to_string(),
            subcategory: Some("rapid".to_string()),
            tags: vec!["test".to_string()],
        };

        // Use send to demonstrate error handling
        match bus_copy.send(topic, msg).await {
            Ok(_) => {}
            Err(BusError::ChannelClosed(_)) => {
                warn!("Bus channel is closed!");
                break;
            }
            Err(e) => {
                warn!("Send error: {}", e);
                break;
            }
        }
    }

    // 4. Monitor statistics
    sleep(Duration::from_secs(2)).await;

    let stats = bus_copy.stats().await;
    info!("📊 Current Statistics:");
    info!("  Active subscriptions: {}", stats.active_subscriptions);
    info!("  Messages sent: {}", stats.messages_sent);
    info!("  Messages delivered: {}", stats.messages_delivered);
    info!("  Messages dropped: {}", stats.messages_dropped);

    // 5. Test unsubscription by signaling the task
    info!("🔌 Testing manual unsubscription...");
    if let Err(e) = shutdown_tx.send(()).await {
        warn!("Failed to send shutdown signal: {}", e);
    } else {
        info!("🔌 Shutdown signal sent to slow processor");
    }

    sleep(Duration::from_millis(100)).await;

    let stats_after_unsub = bus_copy.stats().await;
    info!("📊 After unsubscription:");
    info!(
        "  Active subscriptions: {}",
        stats_after_unsub.active_subscriptions
    );

    // 6. Send final messages
    let final_msg = Arc::new(Message {
        id: 999,
        content: "Final message before shutdown".to_string(),
        priority: 1,
        sender_id: "main".to_string(),
        timestamp: std::time::SystemTime::now(),
    });

    let final_topic = Topic {
        category: "system".to_string(),
        subcategory: Some("shutdown".to_string()),
        tags: vec!["final".to_string()],
    };

    bus_copy.send(final_topic, final_msg).await?;

    // 7. Wait for processing and shutdown
    sleep(Duration::from_secs(3)).await;

    let final_stats = bus_copy.stats().await;
    info!("📊 Final Statistics:");
    info!(
        "  Active subscriptions: {}",
        final_stats.active_subscriptions
    );
    info!("  Messages sent: {}", final_stats.messages_sent);
    info!("  Messages delivered: {}", final_stats.messages_delivered);
    info!("  Messages dropped: {}", final_stats.messages_dropped);

    // Shutdown the bus
    info!("🛑 Shutting down message bus...");
    bus_copy.shutdown().await?;

    // Wait for all tasks to complete
    let _ = tokio::join!(news_task, priority_task, analytics_task, slow_task);

    info!("✅ Comprehensive example completed successfully!");
    Ok(())
}
