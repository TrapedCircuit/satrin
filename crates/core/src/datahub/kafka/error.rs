use std::io;

/// Kafka operation errors
#[derive(Debug, thiserror::Error)]
pub enum KafkaError {
    #[error("Kafka client error: {0}")]
    Client(#[from] rdkafka::error::KafkaError),

    #[error("Topic creation failed: {0}")]
    TopicCreation(String),

    #[error("Message send failed: {0}")]
    Send(String),

    #[error("Message too large: {size} bytes (max: {max})")]
    MessageTooLarge { size: usize, max: usize },

    #[error("Empty payload")]
    EmptyPayload,

    #[error("Serialization error: {0}")]
    Serialize(String),

    #[error("Deserialization error: {0}")]
    Deserialize(String),

    #[error("Subscribe error: {0}")]
    Subscribe(String),

    #[error("Commit error: {0}")]
    Commit(String),

    #[error("Channel closed")]
    ChannelClosed,
}

impl From<ciborium::ser::Error<io::Error>> for KafkaError {
    fn from(e: ciborium::ser::Error<io::Error>) -> Self {
        Self::Serialize(e.to_string())
    }
}

impl From<ciborium::de::Error<io::Error>> for KafkaError {
    fn from(e: ciborium::de::Error<io::Error>) -> Self {
        Self::Deserialize(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, KafkaError>;
