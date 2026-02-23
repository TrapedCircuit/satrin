use serde::{Serialize, de::DeserializeOwned};

use super::error::{KafkaError, Result};

/// Default maximum message size (1MB)
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 1024 * 1024;

/// Maximum message size for Confluent Cloud (8MB)
pub const CONFLUENT_MAX_MESSAGE_SIZE: usize = 8 * 1024 * 1024;

/// Default replication factor
pub const DEFAULT_REPLICATION_FACTOR: i32 = 2;

/// All Kafka topics - centrally defined, compile-time unique.
///
/// To add a new topic:
/// 1. Add a variant here
/// 2. Add its name in `name()`
/// 3. Override config in other methods if needed (defaults apply otherwise)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KafkaTopic {
    UserActivity,
    #[cfg(test)]
    TestOrders,
    #[cfg(test)]
    TestPayments,
}

impl KafkaTopic {
    /// Get the topic name string
    pub const fn name(&self) -> &'static str {
        match self {
            Self::UserActivity => "user_activity",
            #[cfg(test)]
            Self::TestOrders => "test_orders",
            #[cfg(test)]
            Self::TestPayments => "test_payments",
        }
    }

    /// Number of partitions for this topic
    pub const fn partitions(&self) -> i32 {
        match self {
            Self::UserActivity => 1,
            #[cfg(test)]
            Self::TestOrders => 1,
            #[cfg(test)]
            Self::TestPayments => 1,
        }
    }

    /// Replication factor for this topic
    pub const fn replication_factor(&self) -> i32 {
        match self {
            Self::UserActivity => DEFAULT_REPLICATION_FACTOR,
            #[cfg(test)]
            Self::TestOrders => 1,
            #[cfg(test)]
            Self::TestPayments => 1,
        }
    }

    /// Maximum message size in bytes
    pub const fn max_message_size(&self) -> usize {
        match self {
            Self::UserActivity => DEFAULT_MAX_MESSAGE_SIZE,
            #[cfg(test)]
            Self::TestOrders => DEFAULT_MAX_MESSAGE_SIZE,
            #[cfg(test)]
            Self::TestPayments => DEFAULT_MAX_MESSAGE_SIZE,
        }
    }

    /// Get all defined topics (useful for topic creation on startup)
    pub const fn all() -> &'static [KafkaTopic] {
        &[Self::UserActivity]
    }
}

/// Kafka message bound to a specific topic.
///
/// # Example
/// ```ignore
/// impl KafkaMessage for OrderEvent {
///     const TOPIC: KafkaTopic = KafkaTopic::Orders;
///
///     fn partition_key(&self) -> Option<String> {
///         Some(self.order_id.to_string())
///     }
/// }
/// ```
pub trait KafkaMessage: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// The topic this message belongs to (from the centralized enum)
    const TOPIC: KafkaTopic;

    /// Optional partition key for message routing.
    /// Messages with the same key go to the same partition.
    fn partition_key(&self) -> Option<String> {
        None
    }

    /// Get topic name (convenience method)
    fn topic_name() -> &'static str {
        Self::TOPIC.name()
    }

    /// Get number of partitions (convenience method)
    fn partitions() -> i32 {
        Self::TOPIC.partitions()
    }

    /// Get replication factor (convenience method)
    fn replication_factor() -> i32 {
        Self::TOPIC.replication_factor()
    }

    /// Get max message size (convenience method)
    fn max_message_size() -> usize {
        Self::TOPIC.max_message_size()
    }

    /// Serialize message to CBOR bytes
    fn to_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        ciborium::into_writer(self, &mut bytes)?;

        let max = Self::max_message_size();
        if bytes.len() > max {
            return Err(KafkaError::MessageTooLarge { size: bytes.len(), max });
        }
        Ok(bytes)
    }

    /// Deserialize message from CBOR bytes
    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        ciborium::de::from_reader(bytes).map_err(Into::into)
    }
}
