//! Spot token indexing logic.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use super::types::spot::{SpotPool as Pool, SpotToken as Token};
use satrin_core::{
    provider::hyperliquid::{
        HttpClient,
        info::{
            request::SpotMetaAndAssetCtxsRequest,
            response::{SpotAssetCtx, SpotMetaAndAssetCtxs, SpotToken, SpotUniverse},
        },
    },
    schema::{
        network::hyperliquid::{HyperCore, Hyperliquid},
        pool::RawPool,
        stats::pool::state::PoolStateStatisticWithMeta,
        token::RawToken,
    },
    types::{Exchange as _, Network as _},
};

use super::HypercoreIndexer;

/// Collected metadata from spot handling
pub struct SpotMetadata {
    pub pools: Vec<RawPool>,
    pub tokens: Vec<RawToken>,
}

impl HypercoreIndexer {
    /// Handle spot token metadata updates (static version)
    /// Returns collected metadata for ClickHouse batch insert
    pub async fn handle_spot_static(
        http_client: &Arc<HttpClient>,
        cmc_search_cooldown: &mut HashMap<String, Instant>,
    ) -> anyhow::Result<SpotMetadata> {
        const COOLDOWN_DURATION: Duration = Duration::from_secs(3600);

        let pg = crate::utils::get_postgres().await;
        let spots_and_ctxs = http_client.info(SpotMetaAndAssetCtxsRequest).await?;
        tracing::info!("🕸️ Processing {} spot pools", spots_and_ctxs.meta.universe.len());

        let mut collected_pools = Vec::new();
        let mut collected_tokens = Vec::new();

        for pool in spots_and_ctxs.meta.universe.clone() {
            let (base_token, quote_token) = (
                &spots_and_ctxs.meta.tokens[pool.tokens[0]],
                &spots_and_ctxs.meta.tokens[pool.tokens[1]],
            );
            let ctx = &spots_and_ctxs.asset_ctxs[pool.index];
            let symbol = correct_spot_token_symbol(base_token, ctx);

            // token metadata
            let token = match pg.query().get_token(HyperCore.as_str(), &base_token.token_id).await?
            {
                Some(token) if !token.name.is_empty() => token,
                maybe_token => {
                    let cmc_info = match cmc_search_cooldown.get(&symbol) {
                        Some(entry) if entry.elapsed() < COOLDOWN_DURATION => {
                            tracing::warn!("🕸️ cmc search token {symbol} on cooldown");
                            continue;
                        }
                        _ => {
                            // update cooldown
                            cmc_search_cooldown.insert(symbol.clone(), Instant::now());
                            tracing::info!("updated cmc search cooldown for {symbol}");
                            let cmc = crate::utils::get_cmc_provider();
                            match cmc.search_and_get_info(&symbol).await {
                                Ok(Some(v)) => Some(v),
                                Ok(None) => {
                                    tracing::warn!("🕸️ cmc search no result for {symbol}");
                                    None
                                }
                                Err(e) => {
                                    tracing::error!("🕸️ cmc search token {symbol} fail: {}", e);
                                    None
                                }
                            }
                        }
                    };

                    let token =
                        Self::construct_token_metadata(base_token, ctx, cmc_info, &maybe_token);
                    let token = RawToken::from(&token);
                    pg.query().upsert_token(&token).await?;
                    token
                }
            };
            collected_tokens.push(token.clone());
            if token.image_url.is_none() {
                let pg = pg.clone();
                let symbol = correct_spot_token_symbol(base_token, ctx);
                let cooldown_key = format!("spot-image:{}:{}", token.network, token.token_id);

                if !super::image::reserve_image_download(&cooldown_key) {
                    continue;
                }

                tokio::spawn(async move {
                    match super::image::download_and_update_spot_image(&pg, token, &symbol).await {
                        Ok(()) => {
                            super::image::clear_image_download_cooldown(&cooldown_key);
                        }
                        Err(e) => {
                            tracing::error!("🕸️ Error downloading and updating spot image: {}", e);
                            // Failure - keep the cooldown until it expires.
                        }
                    }
                });
            }

            // pool metadata
            let pool = match pg
                .query()
                .get_pool(HyperCore.as_str(), Hyperliquid.as_str(), &pool.name)
                .await?
            {
                Some(pool) => pool,
                None => {
                    let pool = Self::construct_pool_metadata(&pool, base_token, quote_token)?;
                    let pool = RawPool::from(&pool);
                    pg.query().upsert_pool(&pool).await?;
                    pool
                }
            };
            collected_pools.push(pool);
        }

        Ok(SpotMetadata { pools: collected_pools, tokens: collected_tokens })
    }

    /// Construct token metadata from spot token and context
    pub fn construct_token_metadata(
        spot_token: &SpotToken,
        ctx: &SpotAssetCtx,
        cmc_info: Option<satrin_core::provider::coinmarketcap::TokenInfo>,
        maybe_token: &Option<RawToken>,
    ) -> Token {
        let symbol = correct_spot_token_symbol(spot_token, ctx);
        let cmc_info = cmc_info.unwrap_or_default();

        Token {
            token_id: spot_token.token_id.clone(),
            name: spot_token.full_name.clone().unwrap_or_default(),
            symbol,
            decimals: spot_token.wei_decimals,
            circulating_supply: cmc_info.circulating_supply,
            total_supply: cmc_info.total_supply,
            created_at: maybe_token.as_ref().and_then(|t| t.created_at),
            creator: maybe_token.as_ref().and_then(|t| t.creator.clone()),
            image_url: maybe_token.as_ref().and_then(|t| t.image_url.clone()),
            additional_info: serde_json::Value::default(),
        }
    }

    /// Construct pool metadata from spot universe and tokens
    pub fn construct_pool_metadata(
        pool: &SpotUniverse,
        base_token: &SpotToken,
        quote_token: &SpotToken,
    ) -> anyhow::Result<Pool> {
        let raw_pool = Pool {
            pool_id: pool.name.clone(),
            base_token_id: base_token.token_id.clone(),
            base_token_symbol: base_token.name.clone(),
            quote_token_id: quote_token.token_id.clone(),
            quote_token_symbol: quote_token.name.clone(),
            created_at: None,
            creator: None,
            additional_info: serde_json::Value::default(),
        };

        Ok(raw_pool)
    }

    /// Handle spot webdata and return pool state statistics for batch insert
    pub async fn handle_spot_webdata_static(
        http_client: &Arc<HttpClient>,
    ) -> anyhow::Result<Vec<PoolStateStatisticWithMeta>> {
        let spots_and_ctxs = http_client.info(SpotMetaAndAssetCtxsRequest).await?;
        Self::extract_pool_state_statistics(&spots_and_ctxs).await
    }

    /// Extract pool state statistics from spot meta and asset contexts
    async fn extract_pool_state_statistics(
        spots_and_ctxs: &SpotMetaAndAssetCtxs,
    ) -> anyhow::Result<Vec<PoolStateStatisticWithMeta>> {
        let redis = crate::utils::get_redis().await;
        let now = chrono::Utc::now().timestamp_millis();
        let mut snapshots = Vec::with_capacity(spots_and_ctxs.meta.universe.len());

        for pool in &spots_and_ctxs.meta.universe {
            let base_token = &spots_and_ctxs.meta.tokens[pool.tokens[0]];
            let quote_token = &spots_and_ctxs.meta.tokens[pool.tokens[1]];

            // Get context for this pool
            let ctx = match spots_and_ctxs.asset_ctxs.get(pool.index) {
                Some(c) => c,
                None => continue,
            };

            let mark_px = ctx.mark_px.parse::<f64>().unwrap_or(0.0);
            let day_volume = ctx.day_ntl_vlm.parse::<f64>().unwrap_or(0.0);

            // Note: liquidity is not directly available from spot API
            // It would need to be calculated from order book depth
            let liquidity =
                match redis.get_snapshot_total_sz(Hyperliquid.as_str(), &pool.name).await? {
                    Some(total_sz) => total_sz * mark_px,
                    _ => {
                        tracing::error!(
                            "🕸️ Error getting spot snapshot total size: not exist {{pool_id: {}}}",
                            pool.name
                        );
                        continue;
                    }
                };

            let snapshot = PoolStateStatisticWithMeta {
                network: HyperCore.as_str().to_string(),
                exchange: Hyperliquid.as_str().to_string(),
                pool_id: pool.name.clone(),
                base: base_token.token_id.clone(),
                quote: quote_token.token_id.clone(),
                ts: now,
                px: mark_px,
                liquidity,
                day_volume,
            };
            snapshots.push(snapshot);
        }

        Ok(snapshots)
    }
}

fn correct_spot_token_symbol(spot_token: &SpotToken, ctx: &SpotAssetCtx) -> String {
    // Determine symbol for image URL
    if spot_token.name.starts_with("0x") {
        tracing::warn!(
            "Token name appears to be an address: {}, trying to use coin field",
            spot_token.name
        );
        if !ctx.coin.is_empty() && !ctx.coin.starts_with("0x") {
            ctx.coin.clone()
        } else {
            tracing::error!(
                "Cannot determine symbol for token {}, using fallback",
                spot_token.token_id
            );
            "UNKNOWN".to_string()
        }
    } else {
        spot_token.name.clone()
    }
}
