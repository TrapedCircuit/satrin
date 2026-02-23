use std::{env, sync::OnceLock};

pub struct Config {
    pub port: u16,

    pub clickhouse_url: String,
    pub clickhouse_user: String,
    pub clickhouse_password: String,
    pub clickhouse_database: String,

    pub pg_url: String,
    pub pg_max_connections: u32,

    pub redis_url: String,

    pub kafka_bootstrap_servers: String,
    pub kafka_api_key: String,
    pub kafka_api_secret: String,
    // for consumer group id
    pub kafka_group_id: String,
}

impl Config {
    pub fn get() -> &'static Config {
        static INSTANCE: OnceLock<Config> = OnceLock::new();

        INSTANCE.get_or_init(|| Config {
            port: env::var("PORT").unwrap_or_else(|_| "3000".to_string()).parse::<u16>().unwrap(),
            clickhouse_url: env::var("CLICKHOUSE_URL")
                .unwrap_or_else(|_| "http://localhost:8123".to_string()),
            clickhouse_user: env::var("CLICKHOUSE_USER").unwrap_or_else(|_| "default".to_string()),
            clickhouse_password: env::var("CLICKHOUSE_PASSWORD")
                .unwrap_or_else(|_| "default".to_string()),
            clickhouse_database: env::var("CLICKHOUSE_DATABASE")
                .unwrap_or_else(|_| "superstack".to_string()),
            pg_url: env::var("PG_URL").unwrap_or_else(|_| {
                "postgres://postgres:password@localhost:5432/superstack".to_string()
            }),
            pg_max_connections: env::var("PG_MAX_CONNECTIONS")
                .unwrap_or_else(|_| "10".to_string())
                .parse::<u32>()
                .unwrap(),
            redis_url: env::var("REDIS_URL")
                .unwrap_or_else(|_| "redis://localhost:6379".to_string()),

            kafka_bootstrap_servers: env::var("KAFKA_BOOTSTRAP_SERVERS")
                .unwrap_or_else(|_| "localhost:9092".to_string()),
            kafka_api_key: env::var("KAFKA_API_KEY").unwrap_or_else(|_| "".to_string()),
            kafka_api_secret: env::var("KAFKA_API_SECRET").unwrap_or_else(|_| "".to_string()),
            kafka_group_id: env::var("KAFKA_GROUP_ID")
                .unwrap_or_else(|_| "superstack_aggregator_consumer".to_string()),
        })
    }
}
