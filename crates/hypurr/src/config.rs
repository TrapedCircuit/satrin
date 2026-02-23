use dotenv::dotenv;
use std::sync::OnceLock;

#[derive(Debug)]
pub struct Config {
    pub hl_dir: String,
    pub watch_interval_secs: u64,
    pub push_books_interval_millis: u64,

    pub redis_url: String,

    pub pg_url: String,
    pub pg_max_connections: u32,

    pub kafka_bootstrap_servers: String,
    pub kafka_api_key: String,
    pub kafka_api_secret: String,

    pub clickhouse_url: String,
    pub clickhouse_user: String,
    pub clickhouse_password: String,
    pub clickhouse_database: String,

    pub state_save_interval_blocks: u64,

    pub health_port: u16,
    pub wallet_redis_url: String,

    pub coinglasuperstack_api_key: String,
}

impl Config {
    pub fn get() -> &'static Config {
        static INSTANCE: OnceLock<Config> = OnceLock::new();

        INSTANCE.get_or_init(|| {
            dotenv().ok();

            let hl_dir = std::env::var("HL_DIR").expect("HL_DIR not set");

            let watch_interval_secs =
                std::env::var("WATCH_INTERVAL_SECS").unwrap_or_else(|_| "60".to_string());
            let push_books_interval_millis =
                std::env::var("PUSH_BOOKS_INTERVAL_MILLIS").unwrap_or_else(|_| "500".to_string());
            let redis_url = std::env::var("REDIS_URL").expect("REDIS_URL not set");
            let pg_url = std::env::var("PG_URL").expect("PG_URL not set");
            let pg_max_connections =
                std::env::var("PG_MAX_CONNECTIONS").unwrap_or_else(|_| "100".to_string());
            let state_save_interval_blocks =
                std::env::var("STATE_SAVE_INTERVAL_BLOCKS").unwrap_or_else(|_| "10000".to_string());

            let clickhouse_url = std::env::var("CLICKHOUSE_URL").expect("CLICKHOUSE_URL not set");
            let clickhouse_user =
                std::env::var("CLICKHOUSE_USER").expect("CLICKHOUSE_USER not set");
            let clickhouse_password =
                std::env::var("CLICKHOUSE_PASSWORD").expect("CLICKHOUSE_PASSWORD not set");
            let clickhouse_database =
                std::env::var("CLICKHOUSE_DATABASE").expect("CLICKHOUSE_DATABASE not set");

            let kafka_bootstrap_servers =
                std::env::var("KAFKA_BOOTSTRAP_SERVERS").expect("KAFKA_BOOTSTRAP_SERVERS not set");
            let kafka_api_key = std::env::var("KAFKA_API_KEY").expect("KAFKA_API_KEY not set");
            let kafka_api_secret =
                std::env::var("KAFKA_API_SECRET").expect("KAFKA_API_SECRET not set");

            let health_port = std::env::var("HEALTH_PORT").unwrap_or_else(|_| "8080".to_string());
            let wallet_redis_url =
                std::env::var("WALLET_REDIS_URL").expect("WALLET_REDIS_URL not set");

            let coinglasuperstack_api_key =
                std::env::var("COINGLASS_API_KEY").expect("COINGLASS_API_KEY not set");

            Config {
                hl_dir,
                watch_interval_secs: watch_interval_secs.parse().unwrap(),
                push_books_interval_millis: push_books_interval_millis.parse().unwrap(),
                redis_url,
                pg_url,
                pg_max_connections: pg_max_connections.parse().unwrap(),
                kafka_bootstrap_servers,
                kafka_api_key,
                kafka_api_secret,
                state_save_interval_blocks: state_save_interval_blocks.parse().unwrap(),
                clickhouse_url,
                clickhouse_user,
                clickhouse_password,
                clickhouse_database,
                health_port: health_port.parse().unwrap(),
                wallet_redis_url,
                coinglasuperstack_api_key,
            }
        })
    }
}
