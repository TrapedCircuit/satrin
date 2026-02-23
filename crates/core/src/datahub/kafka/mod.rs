mod config;
mod consumer;
mod error;
mod producer;
mod topic;

pub use config::{Compression, KafkaConfig};
pub use consumer::{ConsumerBuilder, KafkaConsumer, MultiConsumer, OffsetReset, TypedConsumer};
pub use error::{KafkaError, Result};
pub use producer::KafkaProducer;
pub use topic::{
    CONFLUENT_MAX_MESSAGE_SIZE, DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_REPLICATION_FACTOR, KafkaMessage,
    KafkaTopic,
};

// Re-export rdkafka Message trait for low-level message handling
pub use rdkafka::message::Message;
