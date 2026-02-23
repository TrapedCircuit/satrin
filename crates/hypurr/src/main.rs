use std::path::PathBuf;

use satrin_core::{
    datahub::{clickhouse::ClickHouseClient, postgres::PostgresClient, redis::RedisClient},
    provider::wallet::cache::WalletUserCache,
    tracing::setup_tracing,
};

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

use satrin_hypurr::{
    config::Config,
    global_ctxs::{initialize_global_ctxs, spawn_global_ctxs_updater},
    health,
    parsers::Parsers,
    processors::Processors,
    utils::get_kafka_producer,
    watcher::{DirGroupWatcher, DirWatcher, FileCmp, FileWatcher, SearchPolicy, Upstream},
};
use tokio::signal;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() {
    dotenv::dotenv().ok();
    setup_tracing();

    let config = Config::get();

    let redis = RedisClient::new(&config.redis_url).await.expect("redis");

    // Initialize Kafka producer and create topics
    let _kafka_producer = get_kafka_producer().await;

    // Initialize Clickhouse
    let clickhouse = ClickHouseClient::new(
        &config.clickhouse_url,
        &config.clickhouse_user,
        &config.clickhouse_password,
        &config.clickhouse_database,
    );

    let pg = PostgresClient::new(&config.pg_url, config.pg_max_connections, true).await.unwrap();
    // health check server
    let health_server_handle = tokio::spawn({
        let postgres = pg.clone();
        let redis = redis.clone();
        let clickhouse = clickhouse.clone();
        async move {
            health::start_health_server(postgres, redis, clickhouse, config.health_port)
                .await
                .expect("health server");
        }
    });

    // watcher
    let rmp_watcher = FileWatcher::new(
        PathBuf::from(&config.hl_dir).join("hyperliquid_data").join("abci_state.rmp"),
        config.watch_interval_secs,
        10, // channel_capacity
    );

    let data_dir = PathBuf::from(&config.hl_dir).join("data");

    // Create node_fills watcher for {day}/{hour} structure
    let node_fills_watcher = DirGroupWatcher::new(
        data_dir.join("node_fills_by_block").join("hourly"),
        config.watch_interval_secs,
        SearchPolicy::NonRecursive(vec![FileCmp::ByNumLike, FileCmp::ByNumLike]), // day, hour
        Default::default(),
        128, // channel_capacity: up to 128 hour files
    );
    let latest_node_fills_watcher = DirWatcher::new(
        data_dir.join("node_fills_by_block").join("hourly"),
        config.watch_interval_secs,
        SearchPolicy::NonRecursive(vec![FileCmp::ByNumLike, FileCmp::ByNumLike]), // day, hour
        Default::default(),
        128, // channel_capacity
    );

    // Create order_status watcher for {day}/{hour} structure
    let order_status_watcher = DirWatcher::new(
        data_dir.join("node_order_statuses_by_block").join("hourly"),
        config.watch_interval_secs,
        SearchPolicy::NonRecursive(vec![FileCmp::ByNumLike, FileCmp::ByNumLike]), // day, hour
        Default::default(),
        128, // channel_capacity
    );
    let order_status_group_watcher = DirGroupWatcher::new(
        data_dir.join("node_order_statuses_by_block").join("hourly"),
        config.watch_interval_secs,
        SearchPolicy::NonRecursive(vec![FileCmp::ByNumLike, FileCmp::ByNumLike]), // day, hour
        Default::default(),
        128, // channel_capacity
    );

    // Create misc_events watcher for {day}/{hour} structure
    let misc_events_watcher = DirGroupWatcher::new(
        data_dir.join("misc_events_by_block").join("hourly"),
        config.watch_interval_secs,
        SearchPolicy::NonRecursive(vec![FileCmp::ByNumLike, FileCmp::ByNumLike]), // day, hour
        Default::default(),
        128, // channel_capacity
    );
    let latest_misc_events_watcher = DirWatcher::new(
        data_dir.join("misc_events_by_block").join("hourly"),
        config.watch_interval_secs,
        SearchPolicy::NonRecursive(vec![FileCmp::ByNumLike, FileCmp::ByNumLike]), // day, hour
        Default::default(),
        128, // channel_capacity
    );

    let order_diff_watcher = DirWatcher::new(
        data_dir.join("node_raw_book_diffs_by_block").join("hourly"),
        config.watch_interval_secs,
        SearchPolicy::NonRecursive(vec![FileCmp::ByNumLike, FileCmp::ByNumLike]), // day, hour
        Default::default(),
        128, // channel_capacity
    );

    let actions_watcher = DirGroupWatcher::new(
        data_dir.join("replica_cmds"),
        config.watch_interval_secs,
        SearchPolicy::NonRecursive(vec![
            FileCmp::ByIsoTimestamp,
            FileCmp::ByNumLike,
            FileCmp::ByNumLike,
        ]), // timestamp, yyyymmdd, block number
        Default::default(),
        128, // channel_capacity
    );

    let cancel = CancellationToken::new();

    // Initialize global contexts
    tracing::info!("Initializing global contexts...");
    if let Err(e) = initialize_global_ctxs().await {
        tracing::error!("Failed to initialize global contexts: {}", e);
        return;
    }

    // Create components
    let upstream = Upstream::new(
        rmp_watcher,
        node_fills_watcher,
        latest_node_fills_watcher,
        order_status_watcher,
        order_status_group_watcher,
        order_diff_watcher,
        misc_events_watcher,
        latest_misc_events_watcher,
        actions_watcher,
        cancel.clone(),
    );
    let parsers = Parsers::new(&upstream, cancel.clone());
    let wallet_user_cache =
        WalletUserCache::new(&config.redis_url, Some("hypurr_wallet_user_cache"))
            .await
            .expect("wallet_user_cache");

    let (processors, parsers) =
        Processors::builder(parsers, redis, pg, clickhouse, wallet_user_cache, cancel.clone())
            .enable_all()
            .build()
            .await;

    // Start All components
    let global_ctxs_handle = spawn_global_ctxs_updater().await.unwrap();
    let upstream_handle = tokio::spawn(upstream.run());
    let parser_handle = tokio::spawn(parsers.run());
    let processors_handle = tokio::spawn(processors.run());

    // ctrl-c
    tokio::select! {
        _ = signal::ctrl_c() => {
            tracing::info!("ctrlc received, cancelling");
            cancel.cancel();
        }
        _ = global_ctxs_handle => {
            tracing::info!("global ctxs handle stopped");
        }
        _ = upstream_handle => {
            tracing::info!("upstream handle stopped");
        }
        _ = parser_handle => {
            tracing::info!("parser handle stopped");
        }
        _ = processors_handle => {
            tracing::info!("processors handle stopped");
        }
        _ = health_server_handle => {
            tracing::info!("health server handle stopped");
        }
    }
}
