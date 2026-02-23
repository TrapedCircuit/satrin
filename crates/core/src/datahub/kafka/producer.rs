use std::time::Duration;

use rdkafka::{
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    producer::{FutureProducer, FutureRecord, Producer},
};

use super::{
    config::KafkaConfig,
    error::{KafkaError, Result},
    topic::KafkaMessage,
};

/// Kafka producer client
#[derive(Clone)]
pub struct KafkaProducer {
    config: KafkaConfig,
    producer: FutureProducer,
}

impl KafkaProducer {
    /// Create a new Kafka producer
    pub fn new(config: &KafkaConfig) -> Result<Self> {
        let producer: FutureProducer =
            config.to_client_config().create().map_err(KafkaError::Client)?;

        tracing::info!("Kafka producer connected to: {}", config.bootstrap_servers);

        Ok(Self { config: config.clone(), producer })
    }

    /// Send a message to its topic
    ///
    /// The topic is determined by the message's `KafkaMessage::TOPIC` constant.
    ///
    /// # Example
    /// ```ignore
    /// producer.send(&order_event).await?;
    /// ```
    pub async fn send<M: KafkaMessage>(&self, message: &M) -> Result<()> {
        let payload = message.to_bytes()?;
        let key = message.partition_key();

        let mut record = FutureRecord::to(M::topic_name()).payload(&payload);
        if let Some(ref k) = key {
            record = record.key(k);
        }

        self.producer
            .send(record, Duration::from_secs(10))
            .await
            .map_err(|(e, _)| KafkaError::Send(e.to_string()))?;

        Ok(())
    }

    /// Send multiple messages of the same type
    pub async fn send_batch<M: KafkaMessage>(&self, messages: &[M]) -> Result<()> {
        for msg in messages {
            self.send(msg).await?;
        }
        Ok(())
    }

    /// Flush all pending messages
    pub fn flush(&self, timeout: Duration) {
        if let Err(e) = self.producer.flush(timeout) {
            tracing::error!("Failed to flush producer: {}", e);
        }
    }

    /// Create a topic for a message type if it doesn't exist
    ///
    /// # Example
    /// ```ignore
    /// producer.ensure_topic::<OrderEvent>().await?;
    /// ```
    pub async fn ensure_topic<M: KafkaMessage>(&self) -> Result<()> {
        if self.topic_exists(M::topic_name()).await? {
            return Ok(());
        }
        self.create_topic::<M>().await
    }

    /// Create a topic for a message type
    pub async fn create_topic<M: KafkaMessage>(&self) -> Result<()> {
        let admin: AdminClient<DefaultClientContext> =
            self.config.to_client_config().create().map_err(KafkaError::Client)?;

        let topic = NewTopic::new(
            M::topic_name(),
            M::partitions(),
            TopicReplication::Fixed(M::replication_factor()),
        );

        let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));

        let results = admin
            .create_topics(&[topic], &opts)
            .await
            .map_err(|e| KafkaError::TopicCreation(e.to_string()))?;

        for result in results {
            match result {
                Ok(_) => tracing::info!("Topic '{}' created", M::topic_name()),
                Err((_, rdkafka::error::RDKafkaErrorCode::TopicAlreadyExists)) => {
                    tracing::debug!("Topic '{}' already exists", M::topic_name());
                }
                Err((name, code)) => {
                    return Err(KafkaError::TopicCreation(format!(
                        "Failed to create topic '{}': {:?}",
                        name, code
                    )));
                }
            }
        }

        Ok(())
    }

    /// Check if a topic exists
    pub async fn topic_exists(&self, topic_name: &str) -> Result<bool> {
        let metadata = self
            .producer
            .client()
            .fetch_metadata(Some(topic_name), Duration::from_secs(10))
            .map_err(KafkaError::Client)?;

        Ok(metadata.topics().iter().any(|t| t.name() == topic_name && t.error().is_none()))
    }

    /// List all topics
    pub async fn list_topics(&self) -> Result<Vec<String>> {
        let metadata = self
            .producer
            .client()
            .fetch_metadata(None, Duration::from_secs(10))
            .map_err(KafkaError::Client)?;

        Ok(metadata.topics().iter().map(|t| t.name().to_string()).collect())
    }

    /// Delete topics (use with caution)
    #[cfg(test)]
    pub async fn delete_topics(&self, topics: &[&str]) -> Result<()> {
        let admin: AdminClient<DefaultClientContext> =
            self.config.to_client_config().create().map_err(KafkaError::Client)?;

        admin
            .delete_topics(topics, &AdminOptions::new())
            .await
            .map_err(|e| KafkaError::TopicCreation(e.to_string()))?;

        Ok(())
    }
}
