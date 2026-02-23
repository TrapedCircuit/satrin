use std::{env, sync::OnceLock};
use uuid::Uuid;

// ============================================================================
// API Config
// ============================================================================

pub struct ApiConfig {
    pub port: u16,
    pub redis_url: String,

    // ClickHouse configuration
    pub clickhouse_url: String,
    pub clickhouse_user: String,
    pub clickhouse_password: String,
    pub clickhouse_database: String,

    // indexer config
    pub indexer_database_url: String,
    pub indexer_max_connections: u32,
    pub indexer_need_migrate: bool,
}

impl ApiConfig {
    pub fn get() -> &'static ApiConfig {
        static INSTANCE: OnceLock<ApiConfig> = OnceLock::new();
        INSTANCE.get_or_init(|| ApiConfig::from_env())
    }

    pub fn from_env() -> ApiConfig {
        let port = env::var("PORT").unwrap_or_else(|_| "3000".to_string());

        // indexer config
        let indexer_database_url =
            env::var("POSTGRES_INDEXER_DATABASE_URL").expect("INDEXER_DATABASE_URL is not set");
        let indexer_max_connections = env::var("POSTGRES_INDEXER_MAX_CONNECTIONS")
            .unwrap_or_else(|_| "30".to_string())
            .parse::<u32>()
            .unwrap();
        let indexer_need_migrate = env::var("POSTGRES_INDEXER_NEED_MIGRATE")
            .unwrap_or_else(|_| "false".to_string())
            .parse::<bool>()
            .unwrap();

        // ClickHouse configuration
        let clickhouse_url =
            env::var("CLICKHOUSE_URL").unwrap_or_else(|_| "http://localhost:8123".to_string());
        let clickhouse_user = env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_string());
        let clickhouse_password =
            env::var("CLICKHOUSE_PASSWORD").unwrap_or_else(|_| "default".to_string());
        let clickhouse_database =
            env::var("CLICKHOUSE_DATABASE").unwrap_or_else(|_| "superstack".to_string());

        let redis_url = env::var("REDIS_URL").expect("REDIS_URL is not set");

        ApiConfig {
            port: port.parse().unwrap(),
            redis_url,
            clickhouse_url,
            clickhouse_user,
            clickhouse_password,
            clickhouse_database,
            indexer_database_url,
            indexer_max_connections,
            indexer_need_migrate,
        }
    }
}

// ============================================================================
// WebSocket Config
// ============================================================================

#[derive(Debug, Clone)]
pub struct WsConfig {
    pub port: u16,
    pub redis_url: String,
    pub api_service_url: String,
    pub timeout_duration: u64,
    pub kafka: WsKafkaConfig,
}

impl WsConfig {
    pub fn from_env() -> Self {
        Self {
            port: env::var("WEBSOCKET_PORT").ok().and_then(|s| s.parse().ok()).unwrap_or(8080),
            api_service_url: env::var("API_SERVICE_URL")
                .unwrap_or_else(|_| "http://localhost:8080".to_string()),
            redis_url: env::var("REDIS_URL")
                .unwrap_or_else(|_| "redis://localhost:6379".to_string()),
            timeout_duration: env::var("TIMEOUT_DURATION")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(60),
            kafka: WsKafkaConfig {
                bootstrap_servers: env::var("KAFKA_BOOTSTRAP_SERVERS")
                    .unwrap_or_else(|_| "localhost:9092".to_string()),
                api_key: env::var("KAFKA_API_KEY").unwrap_or_else(|_| "".to_string()),
                api_secret: env::var("KAFKA_API_SECRET").unwrap_or_else(|_| "".to_string()),
                group_id: {
                    let base = env::var("KAFKA_GROUP_ID")
                        .unwrap_or_else(|_| "superstack_websocket_consumer".to_string());
                    let host = env::var("HOSTNAME")
                        .ok()
                        .filter(|value| !value.is_empty())
                        .unwrap_or_else(|| Uuid::new_v4().to_string());
                    // Always postfix the base group id with a host-specific suffix so each
                    // websocket instance forms its own consumer group.
                    format!("{}-{}", base, host)
                },
                auto_offset_reset: env::var("KAFKA_AUTO_OFFSET_RESET")
                    .unwrap_or_else(|_| "latest".to_string()),
                enable_auto_commit: env::var("KAFKA_ENABLE_AUTO_COMMIT")
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(true),
                session_timeout_ms: env::var("KAFKA_SESSION_TIMEOUT_MS")
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(30000),
                heartbeat_interval_ms: env::var("KAFKA_HEARTBEAT_INTERVAL_MS")
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(10000),
            },
        }
    }
}

#[derive(Debug, Clone)]
pub struct WsKafkaConfig {
    pub bootstrap_servers: String,
    pub group_id: String,
    pub auto_offset_reset: String,
    pub enable_auto_commit: bool,
    pub session_timeout_ms: u32,
    pub heartbeat_interval_ms: u32,
    pub api_key: String,
    pub api_secret: String,
}
