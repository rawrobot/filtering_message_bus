//! Message filtering traits and implementations

/// Trait for filtering messages based on topic and message content
pub trait Filter<T, M>: Send + Sync {
    /// Determine if a message should be delivered to a subscriber
    fn matches(&self, topic: &T, message: &M) -> bool;
}

/// A filter that uses a closure for matching logic
pub struct ClosureFilter<F> {
    filter_fn: F,
}

impl<F> ClosureFilter<F> {
    /// Create a new closure filter
    pub fn new(filter_fn: F) -> Self {
        Self { filter_fn }
    }
}

impl<T, M, F> Filter<T, M> for ClosureFilter<F>
where
    F: Fn(&T, &M) -> bool + Send + Sync,
{
    fn matches(&self, topic: &T, message: &M) -> bool {
        (self.filter_fn)(topic, message)
    }
}

/// A filter that matches topics by exact string comparison
pub struct MatchTopic {
    topic: String,
}

impl MatchTopic {
    /// Create a new topic matcher
    pub fn new(topic: String) -> Self {
        Self { topic }
    }
}

impl<T, M> Filter<T, M> for MatchTopic
where
    T: AsRef<str>,
{
    fn matches(&self, topic: &T, _message: &M) -> bool {
        topic.as_ref() == self.topic
    }
}

/// A filter that uses regular expressions for matching topics
pub struct RegexFilter {
    regex: regex::Regex,
}

impl RegexFilter {
    /// Create a new regex filter
    pub fn new(pattern: &str) -> Result<Self, regex::Error> {
        let regex = regex::Regex::new(pattern)?;
        Ok(Self { regex })
    }
}

impl<T, M> Filter<T, M> for RegexFilter
where
    T: AsRef<str>,
{
    fn matches(&self, topic: &T, _message: &M) -> bool {
        self.regex.is_match(topic.as_ref())
    }
}

/// A filter that uses MQTT-style glob patterns for matching topics
/// Supports:
/// - `*` matches any single level
/// - `#` matches multiple levels (must be at end)
/// - `/` is the level separator
pub struct MQTTGlobFilter {
    pattern: String,
}

impl MQTTGlobFilter {
    /// Create a new MQTT glob filter
    pub fn new(pattern: String) -> Self {
        Self { pattern }
    }

    fn mqtt_match(&self, topic: &str, pattern: &str) -> bool {
        // Handle the special case of "#" matching everything
        if pattern == "#" {
            return true;
        }

        let topic_parts: Vec<&str> = if topic.is_empty() {
            vec![]
        } else {
            topic.split('/').collect()
        };
        let pattern_parts: Vec<&str> = if pattern.is_empty() {
            vec![]
        } else {
            pattern.split('/').collect()
        };

        Self::match_parts_static(&topic_parts, &pattern_parts, 0, 0)
    }

    fn match_parts_static(
        topic_parts: &[&str],
        pattern_parts: &[&str],
        topic_idx: usize,
        pattern_idx: usize,
    ) -> bool {
        // If we've consumed all pattern parts
        if pattern_idx >= pattern_parts.len() {
            // We match if we've also consumed all topic parts
            return topic_idx >= topic_parts.len();
        }

        let pattern_part = pattern_parts[pattern_idx];

        // Handle multi-level wildcard "#"
        if pattern_part == "#" {
            // "#" must be the last part of the pattern
            return pattern_idx == pattern_parts.len() - 1;
        }

        // If we've consumed all topic parts but still have pattern parts (and it's not "#")
        if topic_idx >= topic_parts.len() {
            return false;
        }

        let topic_part = topic_parts[topic_idx];

        // Handle single-level wildcard "*"
        if pattern_part == "*" {
            // "*" matches any single level
            return Self::match_parts_static(
                topic_parts,
                pattern_parts,
                topic_idx + 1,
                pattern_idx + 1,
            );
        }

        // Handle exact match
        if pattern_part == topic_part {
            return Self::match_parts_static(
                topic_parts,
                pattern_parts,
                topic_idx + 1,
                pattern_idx + 1,
            );
        }

        // No match
        false
    }
}

impl<T, M> Filter<T, M> for MQTTGlobFilter
where
    T: AsRef<str>,
{
    fn matches(&self, topic: &T, _message: &M) -> bool {
        self.mqtt_match(topic.as_ref(), &self.pattern)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestTopic(String);
    struct TestMessage(String);

    impl AsRef<str> for TestTopic {
        fn as_ref(&self) -> &str {
            &self.0
        }
    }

    #[test]
    fn test_closure_filter() {
        let filter =
            ClosureFilter::new(|topic: &TestTopic, _: &TestMessage| topic.0.starts_with("test"));

        assert!(filter.matches(
            &TestTopic("test123".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("other".to_string()),
            &TestMessage("msg".to_string())
        ));
    }

    #[test]
    fn test_closure_filter_with_message() {
        let filter = ClosureFilter::new(|topic: &TestTopic, msg: &TestMessage| {
            topic.0 == "test" && msg.0.len() > 3
        });

        assert!(filter.matches(
            &TestTopic("test".to_string()),
            &TestMessage("long".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("test".to_string()),
            &TestMessage("hi".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("other".to_string()),
            &TestMessage("long".to_string())
        ));
    }

    #[test]
    fn test_match_topic() {
        let filter = MatchTopic::new("exact/topic".to_string());

        assert!(filter.matches(
            &TestTopic("exact/topic".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("other/topic".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("exact/topic/more".to_string()),
            &TestMessage("msg".to_string())
        ));
    }

    #[test]
    fn test_regex_filter() {
        let filter = RegexFilter::new(r"^test/\d+$").unwrap();

        assert!(filter.matches(
            &TestTopic("test/123".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(filter.matches(
            &TestTopic("test/456".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("test/abc".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("other/123".to_string()),
            &TestMessage("msg".to_string())
        ));
    }

    #[test]
    fn test_regex_filter_invalid() {
        let result = RegexFilter::new("[invalid");
        assert!(result.is_err());
    }

    #[test]
    fn test_mqtt_glob_exact() {
        let filter = MQTTGlobFilter::new("home/living/temperature".to_string());

        assert!(filter.matches(
            &TestTopic("home/living/temperature".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("home/living/humidity".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("home/living/temperature/sensor".to_string()),
            &TestMessage("msg".to_string())
        ));
    }

    #[test]
    fn test_mqtt_glob_single_wildcard() {
        let filter = MQTTGlobFilter::new("home/*/temperature".to_string());

        assert!(filter.matches(
            &TestTopic("home/living/temperature".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(filter.matches(
            &TestTopic("home/kitchen/temperature".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("home/living/humidity".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("home/living/room/temperature".to_string()),
            &TestMessage("msg".to_string())
        ));
    }

    #[test]
    fn test_mqtt_glob_multi_wildcard() {
        let filter = MQTTGlobFilter::new("home/#".to_string());

        assert!(filter.matches(
            &TestTopic("home/living/temperature".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(filter.matches(
            &TestTopic("home/kitchen".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(filter.matches(
            &TestTopic("home/living/room/sensor/1".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(filter.matches(
            &TestTopic("home".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("office/room".to_string()),
            &TestMessage("msg".to_string())
        ));
    }

    #[test]
    fn test_mqtt_glob_root_wildcard() {
        let filter = MQTTGlobFilter::new("#".to_string());

        assert!(filter.matches(
            &TestTopic("home/living/temperature".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(filter.matches(
            &TestTopic("office".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(filter.matches(
            &TestTopic("a/b/c/d/e".to_string()),
            &TestMessage("msg".to_string())
        ));
    }

    #[test]
    fn test_mqtt_glob_mixed_wildcards() {
        let filter = MQTTGlobFilter::new("home/*/sensors/#".to_string());

        assert!(filter.matches(
            &TestTopic("home/living/sensors/temperature".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(filter.matches(
            &TestTopic("home/kitchen/sensors/humidity/1".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(filter.matches(
            &TestTopic("home/bedroom/sensors".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("home/living/lights/main".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("office/main/sensors/temp".to_string()),
            &TestMessage("msg".to_string())
        ));
    }

    #[test]
    fn test_mqtt_glob_edge_cases() {
        // Empty topic
        let filter = MQTTGlobFilter::new("".to_string());
        assert!(filter.matches(&TestTopic("".to_string()), &TestMessage("msg".to_string())));
        assert!(!filter.matches(
            &TestTopic("home".to_string()),
            &TestMessage("msg".to_string())
        ));

        // Single level wildcard at different positions
        let filter = MQTTGlobFilter::new("*/temperature".to_string());
        assert!(filter.matches(
            &TestTopic("home/temperature".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("home/living/temperature".to_string()),
            &TestMessage("msg".to_string())
        ));

        let filter = MQTTGlobFilter::new("home/*".to_string());
        assert!(filter.matches(
            &TestTopic("home/living".to_string()),
            &TestMessage("msg".to_string())
        ));
        assert!(!filter.matches(
            &TestTopic("home/living/room".to_string()),
            &TestMessage("msg".to_string())
        ));
    }
}
