use rdkafka::config::ClientConfig;

/// Compression codec for Kafka messages
#[derive(Debug, Clone, Copy, Default)]
pub enum Compression {
    /// No compression (fastest, largest size)
    #[default]
    None,
    /// GZIP compression (slow, good compression)
    Gzip,
    /// Snappy compression (fast, moderate compression) - recommended
    Snappy,
    /// LZ4 compression (very fast, moderate compression) - recommended for high throughput
    Lz4,
    /// Zstandard compression (configurable speed/ratio)
    Zstd,
}

impl Compression {
    fn as_str(&self) -> &'static str {
        match self {
            Compression::None => "none",
            Compression::Gzip => "gzip",
            Compression::Snappy => "snappy",
            Compression::Lz4 => "lz4",
            Compression::Zstd => "zstd",
        }
    }
}

/// Kafka connection configuration
///
/// # Compression Recommendations
/// - **No compression**: Best for small messages (<1KB)
/// - **LZ4**: Best for high throughput, low latency
/// - **Snappy**: Good balance of speed and compression
/// - **Zstd**: Best compression ratio, slightly slower
/// - **Gzip**: Highest compression, slowest
///
/// # Message Size
/// - Default broker limit: 1MB
/// - Confluent Cloud: up to 8MB
/// - For larger messages, also configure broker's `message.max.bytes`
#[derive(Debug, Clone)]
pub struct KafkaConfig {
    pub bootstrap_servers: String,
    pub api_key: Option<String>,
    pub api_secret: Option<String>,
    pub compression: Compression,
    pub max_message_bytes: Option<usize>,
}

impl KafkaConfig {
    /// Create config for Confluent Cloud (SASL_SSL)
    pub fn confluent(
        bootstrap_servers: impl Into<String>,
        api_key: impl Into<String>,
        api_secret: impl Into<String>,
    ) -> Self {
        Self {
            bootstrap_servers: bootstrap_servers.into(),
            api_key: Some(api_key.into()),
            api_secret: Some(api_secret.into()),
            compression: Compression::default(),
            max_message_bytes: None,
        }
    }

    /// Create config for local/plaintext Kafka
    pub fn plaintext(bootstrap_servers: impl Into<String>) -> Self {
        Self {
            bootstrap_servers: bootstrap_servers.into(),
            api_key: None,
            api_secret: None,
            compression: Compression::default(),
            max_message_bytes: None,
        }
    }

    /// Set compression codec for producer
    ///
    /// Recommended: `Compression::Lz4` for high throughput
    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Set max message size for producer requests
    ///
    /// This should match your broker's `message.max.bytes` setting.
    /// Default is 1MB (1048576 bytes).
    pub fn max_message_bytes(mut self, bytes: usize) -> Self {
        self.max_message_bytes = Some(bytes);
        self
    }

    pub(crate) fn to_client_config(&self) -> ClientConfig {
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", &self.bootstrap_servers);

        match (&self.api_key, &self.api_secret) {
            (Some(key), Some(secret)) if !key.is_empty() && !secret.is_empty() => {
                config
                    .set("security.protocol", "SASL_SSL")
                    .set("sasl.mechanism", "PLAIN")
                    .set("sasl.username", key)
                    .set("sasl.password", secret);
            }
            _ => {
                config.set("security.protocol", "PLAINTEXT");
            }
        }

        // Compression
        config.set("compression.type", self.compression.as_str());

        // Max message size
        if let Some(max_bytes) = self.max_message_bytes {
            config.set("message.max.bytes", max_bytes.to_string());
        }

        config
    }
}
