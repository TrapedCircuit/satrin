use std::{env, sync::OnceLock};

use dotenv::dotenv;

pub struct Config {
    // health server port
    pub port: u16,

    // postgres config
    pub postgres_indexer_database_url: String,
    pub postgres_indexer_max_connections: u32,

    // redis config
    pub redis_url: String,

    // clickhouse config
    pub clickhouse_url: String,
    pub clickhouse_user: String,
    pub clickhouse_password: String,
    pub clickhouse_database: String,

    // 3rd party provider config
    pub cmc_api_key: String,

    // gcs config
    pub gcs_base_url: String, // https://$gcs/files/
    pub static_dir: String,   // /static-bucket
}

impl Config {
    pub fn get() -> &'static Config {
        static INSTANCE: OnceLock<Config> = OnceLock::new();

        INSTANCE.get_or_init(|| {
            dotenv().ok();
            let port = env::var("PORT").unwrap_or_else(|_| "3000".to_string());

            // Postgres Config
            let postgres_indexer_database_url = env::var("PG_URL").expect("PG_URL is not set");
            let postgres_indexer_max_connections = env::var("MAX_DB_CONNECTIONS")
                .unwrap_or("300".to_string())
                .parse::<u32>()
                .expect("POSTGRES_INDEXER_MAX_CONNECTIONS is not a valid number");

            // Redis Config
            let redis_url = env::var("REDIS_URL").expect("REDIS_URL is not set");

            // Clickhouse Config
            let clickhouse_url = env::var("CLICKHOUSE_URL").expect("CLICKHOUSE_URL is not set");
            let clickhouse_user = env::var("CLICKHOUSE_USER").expect("CLICKHOUSE_USER is not set");
            let clickhouse_password =
                env::var("CLICKHOUSE_PASSWORD").expect("CLICKHOUSE_PASSWORD is not set");
            let clickhouse_database =
                env::var("CLICKHOUSE_DATABASE").expect("CLICKHOUSE_DATABASE is not set");

            // 3rd party provider config
            let cmc_api_key = env::var("CMC_API_KEY").expect("CMC_API_KEY is not set");

            // GCS Config
            let gcs_base_url = env::var("GCS_BASE_URL")
                .unwrap_or("https://static.test.superstack.xyz/files".to_string());
            let static_dir = env::var("STATIC_DIR").unwrap_or("/static-bucket".to_string());

            Config {
                port: port.parse().unwrap(),
                postgres_indexer_database_url,
                postgres_indexer_max_connections,
                redis_url,
                clickhouse_url,
                clickhouse_user,
                clickhouse_password,
                clickhouse_database,
                cmc_api_key,
                gcs_base_url,
                static_dir,
            }
        })
    }
}
