//! Lighter indexer module.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use satrin_core::{
    provider::lighter::{HttpClient, WsClient, subscribe::MarketStats},
    schema::{
        network::lighter::Lighter,
        perps::{perp::RawPerp, perp_asset::RawPerpAsset},
        stats::perp::state::PerpStateStatisticWithMeta,
    },
    types::{Exchange, Network},
};
use tokio::task::JoinHandle;

const CMC_COOLDOWN: Duration = Duration::from_secs(3600);

/// Normalize symbol: 1000PEPE -> kPEPE
fn normalize_symbol(perp_id: &str) -> String {
    perp_id.strip_prefix("1000").map(|s| format!("k{s}")).unwrap_or_else(|| perp_id.to_string())
}

/// Collected metadata from lighter indexer
pub struct LighterMetadata {
    pub perps: Vec<RawPerp>,
    pub assets: Vec<RawPerpAsset>,
}

pub struct LighterIndexer {
    http_client: HttpClient,
}

impl Default for LighterIndexer {
    fn default() -> Self {
        Self { http_client: HttpClient::new() }
    }
}

impl LighterIndexer {
    pub const NETWORK: &str = <Lighter as Network>::CHAIN_NAME;
    pub const EXCHANGE: &str = <Lighter as Exchange>::EXCHANGE_NAME;

    pub fn new(http_client: HttpClient) -> Self {
        Self { http_client }
    }

    pub async fn run(self) -> JoinHandle<()> {
        tracing::info!("🕸️ Starting lighter indexer");
        tokio::spawn(async move { self.run_loop().await })
    }

    async fn run_loop(self) {
        let mut poll_interval = tokio::time::interval(Duration::from_secs(15));
        let mut persist_interval = tokio::time::interval(Duration::from_secs(5));
        let mut cmc_cooldown: HashMap<String, Instant> = HashMap::new();

        // State snapshot - maintains current state for each perp
        let mut state_snapshot: HashMap<String, PerpStateStatisticWithMeta> = HashMap::new();
        // market_id -> perp_id mapping (for ws stats lookup)
        let mut market_id_map: HashMap<String, String> = HashMap::new();

        // Metadata buffers for ClickHouse batch insert
        let mut perp_meta_buffer: Vec<RawPerp> = Vec::new();
        let mut asset_meta_buffer: Vec<RawPerpAsset> = Vec::new();

        // Connect to websocket
        let ws_client = match WsClient::connect().await {
            Ok(c) => c,
            Err(e) => {
                tracing::error!("🕸️ Failed to connect lighter ws: {e}");
                return;
            }
        };
        let mut market_stats_sub = match ws_client.subscribe_market_stats().await {
            Ok(s) => s,
            Err(e) => {
                tracing::error!("🕸️ Failed to subscribe market_stats: {e}");
                return;
            }
        };

        loop {
            tokio::select! {
                // Poll order book details every 30s
                _ = poll_interval.tick() => {
                    match self.handle_order_book_poll(
                        &mut state_snapshot,
                        &mut market_id_map,
                        &mut cmc_cooldown,
                    ).await {
                        Ok(metadata) => {
                            perp_meta_buffer.extend(metadata.perps);
                            asset_meta_buffer.extend(metadata.assets);
                        }
                        Err(e) => {
                            tracing::error!("Error handling order book poll: {e}");
                        }
                    }
                }
                // Receive market stats from websocket
                Some(stats) = market_stats_sub.recv() => {
                    Self::handle_market_stats(&mut state_snapshot, &market_id_map, &stats);
                }
                // Persist current state snapshot every 5s
                _ = persist_interval.tick() => {
                    let ch = crate::utils::get_clickhouse().await;

                    // Persist state snapshots
                    if !state_snapshot.is_empty() {
                        let now = chrono::Utc::now().timestamp_millis();
                        let snapshots: Vec<_> = state_snapshot.values_mut()
                            .map(|s| { s.ts = now; s.clone() })
                            .collect();
                        match ch.upsert_perp_state_statistics(&snapshots).await {
                            Ok(()) => tracing::info!("🕸️ Persisted {} lighter state snapshots", snapshots.len()),
                            Err(e) => tracing::error!("Error persisting snapshots: {e}"),
                        }
                    }

                    // Persist perp metadata to ClickHouse
                    if !perp_meta_buffer.is_empty() {
                        match ch.upsert_perp_pairs(&perp_meta_buffer, None).await {
                            Ok(()) => {
                                tracing::info!("🕸️ Inserted {} lighter perp metadata to ClickHouse", perp_meta_buffer.len());
                                perp_meta_buffer.clear();
                            }
                            Err(e) => tracing::error!("Error persisting lighter perp metadata: {e}"),
                        }
                    }

                    // Persist asset metadata to ClickHouse
                    if !asset_meta_buffer.is_empty() {
                        match ch.upsert_perp_tokens(&asset_meta_buffer, None).await {
                            Ok(()) => {
                                tracing::info!("🕸️ Inserted {} lighter asset metadata to ClickHouse", asset_meta_buffer.len());
                                asset_meta_buffer.clear();
                            }
                            Err(e) => tracing::error!("Error persisting lighter asset metadata: {e}"),
                        }
                    }

                    persist_interval.reset();
                }
            }
        }
    }

    /// Handle order book details poll (every 30s)
    /// Updates: open_interest, day_volume, and ensures asset/perp exist in DB
    /// Returns collected metadata for ClickHouse batch insert
    async fn handle_order_book_poll(
        &self,
        state_snapshot: &mut HashMap<String, PerpStateStatisticWithMeta>,
        market_id_map: &mut HashMap<String, String>,
        cmc_cooldown: &mut HashMap<String, Instant>,
    ) -> anyhow::Result<LighterMetadata> {
        let resp = self.http_client.get_order_book_details().await?;
        let active_markets: Vec<_> =
            resp.order_book_details.into_iter().filter(|d| d.status == "active").collect();

        tracing::info!("🕸️ Polled {} active lighter markets", active_markets.len());

        let pg = crate::utils::get_postgres().await;
        let cmc = crate::utils::get_cmc_provider();

        let mut collected_perps = Vec::new();
        let mut collected_assets = Vec::new();

        for detail in active_markets {
            let perp_id = &detail.symbol;
            let symbol = normalize_symbol(perp_id);

            // Update market_id -> perp_id mapping
            market_id_map.insert(detail.market_id.to_string(), perp_id.clone());

            // Ensure asset exists
            let asset = match pg.query().get_perp_asset(Self::NETWORK, perp_id).await? {
                Some(a) if !a.name.is_empty() => {
                    cmc_cooldown.remove(perp_id);
                    a
                }
                _ => {
                    if cmc_cooldown.get(perp_id).is_some_and(|t| t.elapsed() < CMC_COOLDOWN) {
                        continue;
                    }
                    cmc_cooldown.insert(perp_id.clone(), Instant::now());

                    let info =
                        cmc.search_and_get_info(&symbol).await.ok().flatten().unwrap_or_default();
                    let additional_info = info.additioinal_info();
                    let asset = RawPerpAsset {
                        network: Self::NETWORK.to_string(),
                        asset_id: perp_id.clone(),
                        name: info.name,
                        symbol: symbol.clone(),
                        decimals: detail.size_decimals as u8,
                        circulating_supply: info.circulating_supply,
                        total_supply: info.total_supply,
                        created_at: None,
                        updated_at: None,
                        creator: None,
                        image_url: None,
                        asset_class: "crypto".into(),
                        additional_info,
                    };
                    pg.query().upsert_perp_token(&asset).await?;
                    asset
                }
            };
            collected_assets.push(asset.clone());

            // Ensure perp exists
            let perp = match pg.query().get_perp_pair(Self::NETWORK, perp_id).await? {
                Some(p) => p,
                None => {
                    let max_lev =
                        10000u32.checked_div(detail.min_initial_margin_fraction).unwrap_or(0);
                    let perp = RawPerp {
                        network: Self::NETWORK.to_string(),
                        exchange: Self::EXCHANGE.to_string(),
                        pool_id: perp_id.clone(),
                        base_id: symbol.clone(),
                        base_symbol: symbol.clone(),
                        quote_id: "USDC".into(),
                        quote_symbol: "USDC".into(),
                        sz_decimals: detail.size_decimals as i16,
                        max_leverage: max_lev as i64,
                        only_isolated: None,
                        funding_interval: Some("1h".into()),
                        created_at: None,
                        updated_at: None,
                        creator: None,
                        additional_info: serde_json::json!({}),
                    };
                    pg.query().upsert_perp_pair(&perp).await?;
                    perp
                }
            };
            collected_perps.push(perp.clone());

            // Try to copy image from hyperliquid if missing
            if asset.image_url.is_none() &&
                let Some(url) = pg
                    .query()
                    .get_perp_asset("hypercore", &symbol)
                    .await?
                    .and_then(|a| a.image_url)
            {
                pg.query().update_perp_asset_image_url(Self::NETWORK, perp_id, &url).await?;
            }

            // Update or create state snapshot entry
            let now = chrono::Utc::now().timestamp_millis();
            let snapshot = state_snapshot.entry(perp_id.clone()).or_insert_with(|| {
                PerpStateStatisticWithMeta {
                    network: perp.network.clone(),
                    exchange: perp.exchange.clone(),
                    perp_id: perp_id.clone(),
                    base: perp.base_id.clone(),
                    quote: perp.quote_id.clone(),
                    ts: now,
                    px: 0.0,
                    open_interest: 0.0,
                    liquidity: 0.0,
                    day_volume: 0.0,
                    funding_rate: 0.0,
                }
            });
            snapshot.open_interest = detail.open_interest * 2.0;
            snapshot.day_volume = detail.daily_quote_token_volume;
            snapshot.ts = now;
        }

        Ok(LighterMetadata { perps: collected_perps, assets: collected_assets })
    }

    /// Handle market stats from websocket
    /// Updates: open_interest, day_volume, funding_rate, ts
    fn handle_market_stats(
        state_snapshot: &mut HashMap<String, PerpStateStatisticWithMeta>,
        market_id_map: &HashMap<String, String>,
        stats: &HashMap<String, MarketStats>,
    ) {
        let now = chrono::Utc::now().timestamp_millis();

        for (market_id, market_stats) in stats {
            let Some(perp_id) = market_id_map.get(market_id) else {
                continue;
            };

            if let Some(snapshot) = state_snapshot.get_mut(perp_id) {
                snapshot.px = market_stats.mark_price.parse::<f64>().unwrap_or(0.0);
                snapshot.open_interest =
                    market_stats.open_interest.parse::<f64>().unwrap_or(0.0) * 2.0;
                snapshot.day_volume = market_stats.daily_quote_token_volume;
                snapshot.funding_rate = market_stats.current_funding_rate.parse().unwrap_or(0.0);
                snapshot.ts = now;
            }
        }
    }
}
