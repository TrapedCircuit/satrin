use std::{
    collections::HashMap, future::Future, marker::PhantomData, str::FromStr, sync::Arc,
    time::Duration,
};

use futures::StreamExt;
use rdkafka::{
    TopicPartitionList,
    consumer::{Consumer, StreamConsumer},
    message::Message,
};
use tokio::sync::mpsc;

use super::{
    config::KafkaConfig,
    error::{KafkaError, Result},
    topic::KafkaMessage,
};

/// Offset reset strategy
#[derive(Debug, Clone, Copy, Default)]
pub enum OffsetReset {
    #[default]
    Earliest,
    Latest,
}

impl FromStr for OffsetReset {
    type Err = KafkaError;
    fn from_str(s: &str) -> Result<Self> {
        match s {
            "earliest" => Ok(OffsetReset::Earliest),
            "latest" => Ok(OffsetReset::Latest),
            _ => Err(KafkaError::Subscribe(format!("invalid offset reset: {}", s))),
        }
    }
}

/// Kafka consumer builder
#[derive(Clone)]
pub struct ConsumerBuilder {
    kafka_config: KafkaConfig,
    group_id: String,
    auto_commit: bool,
    auto_commit_interval_ms: u64,
    session_timeout_ms: u64,
    heartbeat_interval_ms: u64,
    offset_reset: OffsetReset,
}

impl ConsumerBuilder {
    /// Create a new consumer builder
    pub fn new(kafka_config: &KafkaConfig, group_id: impl Into<String>) -> Self {
        Self {
            kafka_config: kafka_config.clone(),
            group_id: group_id.into(),
            auto_commit: true,
            auto_commit_interval_ms: 1000,
            session_timeout_ms: 10000,
            heartbeat_interval_ms: 3000,
            offset_reset: OffsetReset::Earliest,
        }
    }

    /// Enable or disable auto-commit (default: true)
    pub fn auto_commit(mut self, enabled: bool) -> Self {
        self.auto_commit = enabled;
        self
    }

    /// Set offset reset strategy (default: Earliest)
    pub fn offset_reset(mut self, reset: OffsetReset) -> Self {
        self.offset_reset = reset;
        self
    }

    /// Set session timeout in milliseconds (default: 10000)
    pub fn session_timeout_ms(mut self, ms: u64) -> Self {
        self.session_timeout_ms = ms;
        self
    }

    /// Build and subscribe to a message type's topic
    ///
    /// # Example
    /// ```ignore
    /// let consumer = KafkaConsumer::builder(&config, "my-group")
    ///     .auto_commit(true)
    ///     .subscribe::<OrderEvent>()?;
    /// ```
    pub fn subscribe<M: KafkaMessage>(self) -> Result<TypedConsumer<M>> {
        let consumer = self.build_raw(&[M::topic_name()])?;

        tracing::info!("Consumer '{}' subscribed to topic '{}'", self.group_id, M::topic_name());

        Ok(TypedConsumer {
            consumer,
            group_id: self.group_id,
            auto_commit: self.auto_commit,
            _marker: PhantomData,
        })
    }

    /// Build a multi-topic consumer
    ///
    /// # Example
    /// ```ignore
    /// let mut multi = KafkaConsumer::builder(&config, "my-group")
    ///     .multi();
    ///
    /// let orders_rx = multi.subscribe::<OrderEvent>(100);
    /// let payments_rx = multi.subscribe::<PaymentEvent>(100);
    ///
    /// multi.start();
    ///
    /// tokio::select! {
    ///     Some(order) = orders_rx.recv() => { ... }
    ///     Some(payment) = payments_rx.recv() => { ... }
    /// }
    /// ```
    pub fn multi(self) -> MultiConsumer {
        MultiConsumer { builder: self, topics: Vec::new(), dispatchers: HashMap::new() }
    }

    fn build_raw(&self, topics: &[&str]) -> Result<StreamConsumer> {
        let mut config = self.kafka_config.to_client_config();

        config
            .set("group.id", &self.group_id)
            .set("session.timeout.ms", self.session_timeout_ms.to_string())
            .set("heartbeat.interval.ms", self.heartbeat_interval_ms.to_string())
            .set(
                "auto.offset.reset",
                match self.offset_reset {
                    OffsetReset::Earliest => "earliest",
                    OffsetReset::Latest => "latest",
                },
            );

        if self.auto_commit {
            config
                .set("enable.auto.commit", "true")
                .set("auto.commit.interval.ms", self.auto_commit_interval_ms.to_string());
        } else {
            config.set("enable.auto.commit", "false");
        }

        let consumer: StreamConsumer = config.create().map_err(KafkaError::Client)?;
        consumer.subscribe(topics).map_err(|e| KafkaError::Subscribe(e.to_string()))?;

        Ok(consumer)
    }
}

/// Kafka consumer entry point
pub struct KafkaConsumer;

impl KafkaConsumer {
    /// Create a consumer builder
    ///
    /// # Example
    /// ```ignore
    /// // Single topic
    /// let consumer = KafkaConsumer::builder(&config, "my-group")
    ///     .subscribe::<OrderEvent>()?;
    ///
    /// // Multiple topics with typed receivers
    /// let mut multi = KafkaConsumer::builder(&config, "my-group").multi();
    /// let orders_rx = multi.subscribe::<OrderEvent>(100);
    /// let payments_rx = multi.subscribe::<PaymentEvent>(100);
    /// multi.start();
    /// ```
    pub fn builder(kafka_config: &KafkaConfig, group_id: impl Into<String>) -> ConsumerBuilder {
        ConsumerBuilder::new(kafka_config, group_id)
    }
}

/// A consumer subscribed to a specific message type's topic
pub struct TypedConsumer<M: KafkaMessage> {
    consumer: StreamConsumer,
    group_id: String,
    auto_commit: bool,
    _marker: PhantomData<M>,
}

impl<M: KafkaMessage> TypedConsumer<M> {
    /// Spawn a background task and return a receiver
    pub fn into_channel(self, buffer: usize) -> mpsc::Receiver<M> {
        let (tx, rx) = mpsc::channel(buffer);
        let group_id = self.group_id.clone();
        let auto_commit = self.auto_commit;

        tokio::spawn(async move {
            let mut stream = self.consumer.stream();
            let mut processed = 0u64;
            let mut skipped = 0u64;

            while let Some(result) = stream.next().await {
                match result {
                    Ok(borrowed) => {
                        let msg_result = borrowed
                            .payload()
                            .ok_or(KafkaError::EmptyPayload)
                            .and_then(M::from_bytes);

                        match msg_result {
                            Ok(msg) => {
                                if tx.send(msg).await.is_err() {
                                    tracing::debug!("Channel closed, stopping consumer");
                                    break;
                                }
                                processed += 1;
                            }
                            Err(KafkaError::Deserialize(_)) => skipped += 1,
                            Err(e) => {
                                tracing::error!("Message processing error: {}", e);
                                break;
                            }
                        }

                        if auto_commit {
                            let _ = self
                                .consumer
                                .commit_message(&borrowed, rdkafka::consumer::CommitMode::Async);
                        }
                    }
                    Err(e) => {
                        tracing::error!("Receive error: {}", e);
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                }

                if (processed + skipped).is_multiple_of(10000) && processed > 0 {
                    tracing::debug!(
                        "Consumer '{}': processed={}, skipped={}",
                        group_id,
                        processed,
                        skipped
                    );
                }
            }
        });

        rx
    }

    /// Consume messages with an async callback
    pub async fn for_each<F, Fut>(self, mut f: F) -> Result<()>
    where
        F: FnMut(M) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let auto_commit = self.auto_commit;
        let mut stream = self.consumer.stream();

        while let Some(result) = stream.next().await {
            match result {
                Ok(borrowed) => {
                    let msg_result =
                        borrowed.payload().ok_or(KafkaError::EmptyPayload).and_then(M::from_bytes);

                    match msg_result {
                        Ok(msg) => f(msg).await?,
                        Err(KafkaError::Deserialize(_)) => continue,
                        Err(e) => return Err(e),
                    }

                    if auto_commit {
                        let _ = self
                            .consumer
                            .commit_message(&borrowed, rdkafka::consumer::CommitMode::Async);
                    }
                }
                Err(e) => {
                    tracing::error!("Receive error: {}", e);
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }

        Ok(())
    }

    /// Seek to a specific offset
    pub fn seek(&self, partition: i32, offset: i64) -> Result<()> {
        self.consumer
            .seek(
                M::topic_name(),
                partition,
                rdkafka::Offset::Offset(offset),
                Duration::from_secs(10),
            )
            .map_err(|e| KafkaError::Subscribe(e.to_string()))
    }

    /// Commit offset for a message
    pub fn commit_offset(&self, partition: i32, offset: i64) -> Result<()> {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(M::topic_name(), partition, rdkafka::Offset::Offset(offset + 1))
            .map_err(|e| KafkaError::Commit(e.to_string()))?;

        self.consumer
            .commit(&tpl, rdkafka::consumer::CommitMode::Async)
            .map_err(|e| KafkaError::Commit(e.to_string()))
    }

    /// Get current assignments
    pub fn assignment(&self) -> Result<TopicPartitionList> {
        self.consumer.assignment().map_err(|e| KafkaError::Subscribe(e.to_string()))
    }

    /// Check if the topic exists
    pub fn topic_exists(&self) -> Result<bool> {
        let metadata = self
            .consumer
            .fetch_metadata(Some(M::topic_name()), Duration::from_secs(10))
            .map_err(KafkaError::Client)?;

        Ok(metadata.topics().iter().any(|t| t.name() == M::topic_name() && t.error().is_none()))
    }
}

/// Type-erased message dispatcher that deserializes and sends to a channel
type MessageDispatcher = Arc<dyn Fn(&[u8]) -> bool + Send + Sync>;

/// A multi-topic consumer that returns typed receivers for each topic
///
/// # Example
/// ```ignore
/// let mut multi = KafkaConsumer::builder(&config, "my-group").multi();
///
/// // Subscribe to topics - each returns a typed receiver
/// let orders_rx = multi.subscribe::<OrderEvent>(100);
/// let payments_rx = multi.subscribe::<PaymentEvent>(100);
///
/// // Start consuming in background
/// multi.start();
///
/// // Process messages from multiple topics
/// loop {
///     tokio::select! {
///         Some(order) = orders_rx.recv() => {
///             println!("Got order: {:?}", order);
///         }
///         Some(payment) = payments_rx.recv() => {
///             println!("Got payment: {:?}", payment);
///         }
///     }
/// }
/// ```
pub struct MultiConsumer {
    builder: ConsumerBuilder,
    topics: Vec<&'static str>,
    dispatchers: HashMap<&'static str, MessageDispatcher>,
}

impl MultiConsumer {
    /// Subscribe to a message type's topic and get a typed receiver
    ///
    /// Call this for each topic you want to consume, then call `.start()` to begin.
    pub fn subscribe<M: KafkaMessage>(&mut self, buffer: usize) -> mpsc::Receiver<M> {
        let (tx, rx) = mpsc::channel(buffer);

        self.topics.push(M::topic_name());

        // Create a dispatcher that deserializes and sends to channel
        let dispatcher: MessageDispatcher = Arc::new(move |payload: &[u8]| {
            match M::from_bytes(payload) {
                Ok(msg) => tx.try_send(msg).is_ok(),
                Err(_) => true, // Skip corrupted messages
            }
        });

        self.dispatchers.insert(M::topic_name(), dispatcher);

        rx
    }

    /// Start consuming messages in the background
    ///
    /// Messages will be dispatched to the receivers returned by `subscribe()`.
    /// Returns a handle that can be used to monitor the background task.
    pub fn start(self) -> Result<tokio::task::JoinHandle<()>> {
        if self.topics.is_empty() {
            return Err(KafkaError::Subscribe("No topics subscribed".to_string()));
        }

        let consumer = self.builder.build_raw(&self.topics)?;
        let group_id = self.builder.group_id.clone();
        let auto_commit = self.builder.auto_commit;
        let dispatchers = self.dispatchers;
        let topics = self.topics.clone();

        tracing::info!("MultiConsumer '{}' subscribed to topics: {:?}", group_id, topics);

        let handle = tokio::spawn(async move {
            let mut stream = consumer.stream();
            let mut processed = 0u64;
            let mut skipped = 0u64;
            let mut closed_channels = 0usize;

            while let Some(result) = stream.next().await {
                match result {
                    Ok(borrowed) => {
                        let topic = borrowed.topic();

                        if let Some(dispatcher) = dispatchers.get(topic) {
                            if let Some(payload) = borrowed.payload() {
                                if dispatcher(payload) {
                                    processed += 1;
                                } else {
                                    // Channel closed
                                    closed_channels += 1;
                                    if closed_channels >= dispatchers.len() {
                                        tracing::info!(
                                            "All channels closed, stopping MultiConsumer '{}'",
                                            group_id
                                        );
                                        break;
                                    }
                                }
                            } else {
                                skipped += 1;
                            }
                        } else {
                            skipped += 1;
                        }

                        if auto_commit {
                            let _ = consumer
                                .commit_message(&borrowed, rdkafka::consumer::CommitMode::Async);
                        }
                    }
                    Err(e) => {
                        tracing::error!("MultiConsumer receive error: {}", e);
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                }

                if (processed + skipped).is_multiple_of(10000) && processed > 0 {
                    tracing::debug!(
                        "MultiConsumer '{}': processed={}, skipped={}",
                        group_id,
                        processed,
                        skipped
                    );
                }
            }

            tracing::debug!(
                "MultiConsumer '{}' stopped: processed={}, skipped={}",
                group_id,
                processed,
                skipped
            );
        });

        Ok(handle)
    }
}
