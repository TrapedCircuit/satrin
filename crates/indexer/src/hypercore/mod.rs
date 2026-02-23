//! Hypercore indexer module.
//!
//! This module handles indexing for the Hyperliquid ecosystem, including:
//! - Perpetual futures (perps) metadata, state, and series
//! - Spot tokens metadata, statistics, and series
//! - Image processing for tokens and perps
//! - Trade aggregation using ClickHouse

mod image;
mod perp;
mod spot;
mod types;
mod utils;

pub use perp::PerpMetadata;
pub use spot::SpotMetadata;

use std::{collections::HashMap, sync::Arc, time::Duration};

use satrin_core::provider::hyperliquid::{
    HttpClient, WsClient, info::response::PerpsUniverse,
    subscribe::request::AllDexsAssetCtxsSubscription,
};
use tokio::{sync::RwLock, task::JoinHandle};

/// Helper macro to batch insert and clear buffer on success
macro_rules! batch_insert {
    ($buffer:expr, $name:expr, $insert_expr:expr) => {
        if !$buffer.is_empty() {
            match $insert_expr.await {
                Ok(()) => {
                    tracing::info!("🕸️ Inserted {} {}", $buffer.len(), $name);
                    $buffer.clear();
                }
                Err(e) => {
                    tracing::error!("Error persisting {}: {}", $name, e);
                }
            }
        }
    };
}

/// Hypercore indexer that handles both perp and spot token indexing
pub struct HypercoreIndexer {
    http_client: HttpClient,
    ws_client: WsClient,
}

/// Manager for perp metadata
#[derive(Clone)]
pub struct PerpMetaMgr {
    pub universes: Vec<Vec<PerpsUniverse>>,
    /// dex: "" (legacy), "xyz", "flx", "vntl" .., which index is the order for zip w/ ctxs
    pub dexs: Vec<String>,
}

impl HypercoreIndexer {
    pub fn new(http_client: HttpClient, ws_client: WsClient) -> Self {
        Self { http_client, ws_client }
    }

    /// Start the hypercore indexer
    ///
    /// This spawns two main tasks:
    /// 1. Perp indexer - handles perp metadata, webdata, and series
    /// 2. Spot indexer - handles spot metadata, trades aggregation, and series
    pub async fn run(self) -> anyhow::Result<JoinHandle<()>> {
        tracing::info!("🕸️ Starting hypercore indexer");

        // Share http_client via Arc for both tasks
        let http_client = Arc::new(self.http_client);
        let http_client_perp = Arc::clone(&http_client);
        let http_client_spot = Arc::clone(&http_client);

        // WsClient for perp task
        let mut ws_client = self.ws_client;

        let handle_perp = tokio::spawn(async move {
            let mut perp_interval = tokio::time::interval(Duration::from_secs(60 * 5));
            let metas = Arc::new(RwLock::new(PerpMetaMgr { universes: vec![], dexs: vec![] }));
            let mut cmc_search_cooldown = HashMap::new();

            // Connect to ws
            ws_client.connect().await.expect("Failed to connect WsClient");

            // Subscribe to webdata3
            let mut sub = match ws_client.subscribe(AllDexsAssetCtxsSubscription).await {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!("Failed to subscribe to webdata3: {}", e);
                    return;
                }
            };

            let mut buffer = Vec::new();
            let mut state_persist_interval = tokio::time::interval(Duration::from_secs(1));

            // Metadata buffers for ClickHouse batch insert
            let mut perp_meta_buffer = Vec::new();
            let mut asset_meta_buffer = Vec::new();

            loop {
                tokio::select! {
                    _ = perp_interval.tick() => {
                        match Self::handle_perp_metas_static(&http_client_perp, &metas, &mut cmc_search_cooldown).await {
                            Ok(metadata) => {
                                perp_meta_buffer.extend(metadata.perps);
                                asset_meta_buffer.extend(metadata.assets);
                            }
                            Err(e) => {
                                tracing::error!("Error indexing hypercore perp: {}", e);
                            }
                        }
                    }
                    opt = sub.recv() => {
                        let webdata = match opt {
                            Some(v) => v,
                            None => {
                                tracing::warn!("webdata channel closed, reconnecting...");
                                if let Err(e) = ws_client.connect().await {
                                    tracing::error!("Failed to reconnect WsClient: {}", e);
                                    break;
                                }
                                match ws_client.subscribe(AllDexsAssetCtxsSubscription).await {
                                    Ok(s) => {
                                        sub = s;
                                        continue;
                                    },
                                    Err(e) => {
                                        tracing::error!("Failed to re-subscribe to webdata3: {}", e);
                                        break;
                                    }
                                };
                            }
                        };
                        match Self::handle_perp_webdata_static(&metas, webdata).await {
                            Ok(snapshots) => {
                                buffer.extend(snapshots);
                            }
                            Err(e) => {
                                tracing::error!("Error indexing hypercore perp webdata: {}", e);
                            }
                        }
                    }
                    _ = state_persist_interval.tick() => {
                        let ch = crate::utils::get_clickhouse().await;
                        batch_insert!(buffer, "perp state snapshots", ch.upsert_perp_state_statistics(&buffer));
                        batch_insert!(perp_meta_buffer, "perp metadata", ch.upsert_perp_pairs(&perp_meta_buffer, None));
                        batch_insert!(asset_meta_buffer, "perp asset metadata", ch.upsert_perp_tokens(&asset_meta_buffer, None));
                    }
                }
            }
        });

        let handle_spot = tokio::spawn(async move {
            let mut spot_meta_interval = tokio::time::interval(Duration::from_secs(60));
            let mut spot_state_interval = tokio::time::interval(Duration::from_secs(5));
            let mut cmc_search_cooldown = HashMap::new();
            let mut pool_state_buffer = Vec::new();

            loop {
                tokio::select! {
                    // Poll spot metadata every 60s and persist immediately
                    _ = spot_meta_interval.tick() => {
                        match Self::handle_spot_static(&http_client_spot, &mut cmc_search_cooldown).await {
                            Ok(metadata) => {
                                let ch = crate::utils::get_clickhouse().await;
                                let mut pools = metadata.pools;
                                let mut tokens = metadata.tokens;
                                batch_insert!(pools, "pool metadata", ch.upsert_pools(&pools, None));
                                batch_insert!(tokens, "token metadata", ch.upsert_tokens(&tokens, None));
                            }
                            Err(e) => {
                                tracing::error!("Error indexing hypercore spot metadata: {}", e);
                            }
                        }
                    }
                    // Poll and persist spot state every 5s
                    _ = spot_state_interval.tick() => {
                        match Self::handle_spot_webdata_static(&http_client_spot).await {
                            Ok(snapshots) => pool_state_buffer.extend(snapshots),
                            Err(e) => tracing::error!("Error fetching hypercore spot state: {}", e),
                        }
                        let ch = crate::utils::get_clickhouse().await;
                        batch_insert!(pool_state_buffer, "pool state snapshots", ch.upsert_pool_state_statistics(&pool_state_buffer));
                    }
                }
            }
        });

        Ok(tokio::spawn(async move {
            tokio::select! {
                _ = handle_perp => {
                    tracing::info!("🕸️ Hypercore perp indexer stopped");
                }
                _ = handle_spot => {
                    tracing::info!("🕸️ Hypercore spot indexer stopped");
                }
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use satrin_core::provider::hyperliquid::{
        info::request::AllPerpMetasRequest,
        types::{MAINNET_API_URL, MAINNET_RPC_WS_URL},
    };

    use super::*;

    #[tokio::test]
    async fn test_perp_metas() {
        dotenv::dotenv().ok();
        satrin_core::tracing::setup_tracing();

        let http_client = HttpClient::new(MAINNET_API_URL, MAINNET_RPC_WS_URL);

        let metas = Arc::new(RwLock::new(PerpMetaMgr { universes: vec![], dexs: vec![] }));
        let mut cmc_search_cooldown = HashMap::new();
        HypercoreIndexer::handle_perp_metas_static(
            &Arc::new(http_client),
            &metas,
            &mut cmc_search_cooldown,
        )
        .await
        .unwrap();
        println!(
            "#metas: {}",
            metas
                .read()
                .await
                .universes
                .iter()
                .flatten()
                .map(|v| v.name.clone())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }

    #[tokio::test]
    async fn test_perp_ctxs() {
        dotenv::dotenv().ok();
        satrin_core::tracing::setup_tracing();

        let http_client = HttpClient::mainnet();
        let metas = {
            let mut universes = vec![];
            let mut dexs: Vec<String> = vec![];
            for meta in http_client.info(AllPerpMetasRequest).await.unwrap() {
                // decide dexs order
                if let Some(sym) = meta.universe.first().map(|u| &u.name) {
                    // "xyz:" "flx:" ..
                    let (exchange, _) = super::utils::extract_exchange_and_symbol(sym);
                    if !dexs.contains(&exchange) {
                        dexs.push(exchange);
                    }
                }
                universes.push(meta.universe);
            }
            PerpMetaMgr { universes, dexs }
        };

        let mut client = WsClient::mainnet();
        client.connect().await.unwrap();
        let mut sub = client.subscribe(AllDexsAssetCtxsSubscription).await.unwrap();
        let msg = tokio::time::timeout(Duration::from_secs(10), sub.recv()).await;
        assert!(msg.is_ok());
        let webdata = msg.unwrap().unwrap();
        let mut data = webdata.clone();
        data.correct_dex_name();

        HypercoreIndexer::handle_perp_webdata_static(&Arc::new(RwLock::new(metas)), webdata)
            .await
            .unwrap();
    }
}
