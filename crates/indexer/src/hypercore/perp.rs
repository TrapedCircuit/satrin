//! Perpetual futures (perps) indexing logic.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use satrin_core::{
    provider::hyperliquid::{
        HttpClient,
        info::{request::AllPerpMetasRequest, response::PerpsMetaAndAssetCtxs},
        subscribe::response::AllDexsAssetCtxs,
    },
    schema::{
        network::hyperliquid::HyperCore,
        perps::{perp::RawPerp, perp_asset::RawPerpAsset},
        stats::perp::state::PerpStateStatisticWithMeta,
    },
    types::Network,
};
use tokio::sync::RwLock;

use crate::hypercore::types::perp::{
    AbcdPerp, Asset, FlxPerp, HynaPerp, KmPerp, LegacyPerp, VntlPerp, XyzPerp,
};

use super::{HypercoreIndexer, PerpMetaMgr};

/// Collected metadata from perp handling
pub struct PerpMetadata {
    pub perps: Vec<RawPerp>,
    pub assets: Vec<RawPerpAsset>,
}

impl HypercoreIndexer {
    /// Handle perpetual metadata updates (static version)
    /// Returns collected metadata for ClickHouse batch insert
    pub async fn handle_perp_metas_static(
        http_client: &Arc<HttpClient>,
        metas: &Arc<RwLock<PerpMetaMgr>>,
        cmc_search_cooldown: &mut HashMap<String, Instant>,
    ) -> anyhow::Result<PerpMetadata> {
        const COOLDOWN_DURATION: Duration = Duration::from_secs(3600);

        let pg = crate::utils::get_postgres().await;
        let mut collected_perps = Vec::new();
        let mut collected_assets = Vec::new();

        let universe = {
            let mut universe = vec![];
            let mut dexs: Vec<String> = vec![];
            for meta in http_client.info(AllPerpMetasRequest).await? {
                // decide dexs order
                if let Some(sym) = meta.universe.first().map(|u| &u.name) {
                    // "xyz:" "flx:" ..
                    let (exchange, _) = super::utils::extract_exchange_and_symbol(sym);
                    if !dexs.contains(&exchange) {
                        dexs.push(exchange);
                    }
                }
                universe.push(meta.universe);
            }
            // update metas
            let mut guard = metas.write().await;
            *guard = PerpMetaMgr { universes: universe.clone(), dexs };
            universe
        };

        for perp in universe.into_iter().flatten().filter(|p| !p.is_delisted.unwrap_or(false)) {
            let perp_id = perp.name.clone();
            let (exchange, asset_id) = super::utils::extract_exchange_and_symbol(&perp_id);

            // 1. first asset
            let raw_asset = match pg.query().get_perp_asset(HyperCore.as_str(), &asset_id).await? {
                Some(asset) if !asset.name.is_empty() => asset,
                maybe_asset => {
                    let cmc_info = match cmc_search_cooldown.get(&perp_id) {
                        Some(entry) if entry.elapsed() < COOLDOWN_DURATION => {
                            tracing::warn!("🕸️ cmc search token {perp_id} on cooldown");
                            continue;
                        }
                        _ => {
                            // update cooldown
                            cmc_search_cooldown.insert(asset_id.clone(), Instant::now());
                            tracing::info!("updated cmc search cooldown for {asset_id}");
                            let cmc = crate::utils::get_cmc_provider();
                            match cmc.search_and_get_info(&asset_id).await {
                                Ok(Some(v)) => Some(v),
                                Ok(None) => {
                                    tracing::warn!("🕸️ cmc search no result for {asset_id}");
                                    None
                                }
                                Err(e) => {
                                    tracing::error!("🕸️ cmc search token {asset_id} fail: {}", e);
                                    None
                                }
                            }
                        }
                    };

                    let cmc_info = cmc_info.unwrap_or_default();

                    let additional_info = cmc_info.additioinal_info();
                    let asset = Asset {
                        token_id: asset_id.clone(), // asset_id for token_id (if no address)
                        name: cmc_info.name,
                        symbol: asset_id.clone(),
                        decimals: perp.sz_decimals,
                        circulating_supply: cmc_info.circulating_supply,
                        total_supply: cmc_info.total_supply,
                        created_at: maybe_asset.as_ref().and_then(|a| a.created_at),
                        creator: maybe_asset.as_ref().and_then(|a| a.creator.clone()),
                        image_url: maybe_asset.as_ref().and_then(|a| a.image_url.clone()),
                        additional_info,
                    };
                    let raw_asset = RawPerpAsset::from(&asset);
                    pg.query().upsert_perp_token(&raw_asset).await?;
                    raw_asset
                }
            };

            collected_assets.push(raw_asset.clone());

            // 2. then perp
            let raw_perp = match pg.query().get_perp_pair(HyperCore.as_str(), &perp_id).await? {
                Some(perp_info) => perp_info,
                None => {
                    let base_info = LegacyPerp::new(
                        perp_id.clone(),
                        perp.sz_decimals as i16,
                        perp.max_leverage as i64,
                        perp.only_isolated,
                    );
                    let raw_perp = match exchange.as_str() {
                        "hyperliquid" => RawPerp::from(&base_info),
                        "xyz" => RawPerp::from(&XyzPerp(base_info)),
                        "flx" => RawPerp::from(&FlxPerp(base_info)),
                        "vntl" => RawPerp::from(&VntlPerp(base_info)),
                        "hyna" => RawPerp::from(&HynaPerp(base_info)),
                        "km" => RawPerp::from(&KmPerp(base_info)),
                        "abcd" => RawPerp::from(&AbcdPerp(base_info)),
                        _ => {
                            tracing::error!("🕸️ Unknown exchange: {exchange}");
                            continue;
                        }
                    };

                    tracing::info!("🕸️ Inserting hypercore perp {:?}", raw_perp);
                    let query = pg.query();
                    query.upsert_perp_pair(&raw_perp).await?;
                    raw_perp
                }
            };
            collected_perps.push(raw_perp);

            // try to get image url if not exist
            if raw_asset.image_url.is_none() {
                let cooldown_key = format!("perp-image:{}:{perp_id}", HyperCore.as_str());
                if !super::image::reserve_image_download(&cooldown_key) {
                    continue;
                }

                tokio::spawn(async move {
                    match super::image::download_and_update_perp_image(pg, &perp_id).await {
                        Ok(()) => {
                            super::image::clear_image_download_cooldown(&cooldown_key);
                        }
                        Err(e) => {
                            tracing::error!("🕸️ Error downloading and updating perp image: {}", e);
                            // Failure - keep the cooldown until it expires.
                        }
                    }
                });
            }
        }

        Ok(PerpMetadata { perps: collected_perps, assets: collected_assets })
    }

    /// Handle perpetual webdata updates (static version)
    pub async fn handle_perp_webdata_static(
        metas: &Arc<RwLock<PerpMetaMgr>>,
        mut webdata: AllDexsAssetCtxs,
    ) -> anyhow::Result<Vec<PerpStateStatisticWithMeta>> {
        webdata.correct_dex_name();
        let perps_and_ctxs = {
            let PerpMetaMgr { universes: universe, .. } = metas.read().await.clone();
            let (universes, real_ctxs) = PerpsMetaAndAssetCtxs::sort_by_dex(universe, webdata.ctxs);

            universes.into_iter().zip(real_ctxs)
        };

        let now = chrono::Utc::now().timestamp_millis();
        let pg = crate::utils::get_postgres().await;
        let redis = crate::utils::get_redis().await;

        let mut snapshots = vec![];
        for (perp, ctx) in perps_and_ctxs.filter(|(u, _)| !u.is_delisted.unwrap_or(false)) {
            let perp_id = perp.name.clone();
            let mark_px = ctx.mark_px.parse::<f64>()?;
            let perp_info = match pg.query().get_perp_pair(HyperCore.as_str(), &perp_id).await {
                Ok(Some(perp_info)) => perp_info,
                Ok(None) => {
                    tracing::warn!("🕸️ Perp info not found: {perp_id}");
                    continue;
                }
                Err(e) => {
                    tracing::error!("🕸️ Error getting perp info: {}", e);
                    continue;
                }
            };

            let liquidity = match redis.get_snapshot_total_sz(&perp_info.exchange, &perp_id).await?
            {
                Some(total_sz) => total_sz * mark_px,
                _ => {
                    tracing::error!(
                        "🕸️ Error getting perp snapshot total size: not exist {{perp_id: {perp_id}, exchange: {}}}",
                        perp_info.exchange
                    );
                    continue;
                }
            };

            let perp_state = PerpStateStatisticWithMeta {
                network: perp_info.network.clone(),
                exchange: perp_info.exchange.clone(),
                perp_id: perp_id.clone(),
                base: perp_info.base_id.clone(),
                quote: perp_info.quote_id.clone(),
                ts: now,
                px: mark_px,
                open_interest: ctx.open_interest.parse::<f64>()? * mark_px,
                liquidity,
                funding_rate: ctx.funding.parse::<f64>()?,
                day_volume: ctx.day_ntl_vlm.parse::<f64>()?,
            };
            snapshots.push(perp_state);
        }

        Ok(snapshots)
    }
}
