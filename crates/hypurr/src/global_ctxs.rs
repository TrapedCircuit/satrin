use satrin_core::provider::{
    hyperliquid::{
        HttpClient, WsClient,
        info::{
            request::{AllPerpMetasRequest, SpotMetaAndAssetCtxsRequest},
            response::{
                PerpAssetCtx, PerpsMeta, PerpsMetaAndAssetCtxs, PerpsUniverse, SpotMetaAndAssetCtxs,
            },
        },
        subscribe::{request::AllDexsAssetCtxsSubscription, response::AllDexsAssetCtxs},
    },
    pubsub::Subscription,
};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{OnceCell, RwLock},
    time::Instant,
};

type DexName = String;

/// Global contexts data that can be shared across all threads
#[derive(Clone, Debug, Default)]
pub struct GlobalCtxsData {
    /// update every 10 seconds
    pub perp_universes: Vec<Vec<PerpsUniverse>>,
    /// notified from ws webdata3 and update every 10 seconds
    pub perp_ctxs: Vec<(DexName, Vec<PerpAssetCtx>)>,
    /// update every 10 seconds
    pub spot_ctxs: SpotMetaAndAssetCtxs,
}

impl GlobalCtxsData {
    pub fn get_perp_meta_ctxs(&self) -> PerpsMetaAndAssetCtxs {
        let (universe, asset_ctxs) =
            PerpsMetaAndAssetCtxs::sort_by_dex(self.perp_universes.clone(), self.perp_ctxs.clone());
        PerpsMetaAndAssetCtxs {
            meta: PerpsMeta { universe, margin_tables: Default::default() }, /* margin_table not
                                                                              * used */
            asset_ctxs,
        }
    }
}

/// Global static instance of contexts data
static GLOBAL_CTXS: OnceCell<Arc<RwLock<GlobalCtxsData>>> = OnceCell::const_new();

/// Get the global contexts data instance
async fn get_global_ctxs_data() -> &'static Arc<RwLock<GlobalCtxsData>> {
    GLOBAL_CTXS.get_or_init(|| async { Arc::new(RwLock::new(GlobalCtxsData::default())) }).await
}

/// Initialize global contexts with initial data
pub async fn initialize_global_ctxs() -> anyhow::Result<()> {
    tracing::info!("Initializing global contexts...");

    let api_client = HttpClient::mainnet();
    let perp_metas = api_client.info(AllPerpMetasRequest).await?;
    let spot_ctxs = api_client.info(SpotMetaAndAssetCtxsRequest).await?;

    let mut ws_client = WsClient::mainnet();
    ws_client.connect().await?;
    let mut sub = ws_client.subscribe(AllDexsAssetCtxsSubscription).await?;
    let mut ctxs = tokio::time::timeout(Duration::from_secs(10), sub.recv())
        .await?
        .ok_or_else(|| anyhow::anyhow!("Failed to receive webdata3"))?;
    // Fix empty dex name to "hyperliquid"
    ctxs.correct_dex_name();

    let global_data = get_global_ctxs_data().await;
    let mut data = global_data.write().await;
    data.perp_universes = perp_metas.into_iter().map(|v| v.universe).collect::<Vec<_>>();
    data.perp_ctxs = ctxs.ctxs;
    data.spot_ctxs = spot_ctxs;

    tracing::info!("Global contexts initialized successfully");
    Ok(())
}

/// Rate Limit By 1200 per minute
/// AllMids one request is 2
/// spotCtxs and perpCtxs one request is 20
pub async fn spawn_global_ctxs_updater() -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let api_client = HttpClient::mainnet();
    let mut ws_client = WsClient::mainnet();
    // webdata3 for all perps (include HIP-3)
    let mut sub = connect_and_sub_webdata3(&mut ws_client).await?;

    let h = tokio::spawn(async move {
        tracing::info!("Global contexts updater thread starting...");

        let mut ctx_tick = tokio::time::interval(Duration::from_secs(10));

        // Track last update time for perp dex states
        let mut last_perp_update = Instant::now();
        const PERP_UPDATE_INTERVAL: Duration = Duration::from_secs(10);

        loop {
            tokio::select! {
                _ = ctx_tick.tick() => {
                    let (perp_result, spot_result) =
                    tokio::join!(api_client.info(AllPerpMetasRequest), api_client.info(SpotMetaAndAssetCtxsRequest));

                    match (perp_result, spot_result) {
                        (Ok(perp_metas), Ok(spot_ctxs)) => {
                            let global_data = get_global_ctxs_data().await;
                            let mut data = global_data.write().await;
                            data.perp_universes = perp_metas.into_iter().map(|v| {
                                v.universe
                            }).collect::<Vec<_>>();
                            data.spot_ctxs = spot_ctxs;
                            tracing::debug!("Updated global contexts successfully");
                        }
                        (Err(e), _) => {
                            tracing::error!("Failed to get perps contexts: {}", e);
                        }
                        (_, Err(e)) => {
                            tracing::error!("Failed to get spot contexts: {}", e);
                        }
                    }
                }
                opt = sub.recv() => {
                    let perp_dex_states = match opt {
                        Some(mut v) => {
                            // Fix empty dex name to "hyperliquid"
                            v.correct_dex_name();
                            v.ctxs
                        },
                        None => {
                            tracing::error!("Webdata3 channel disconnected, reconnecting...");
                            match connect_and_sub_webdata3(&mut ws_client).await {
                                Ok(v) => {
                                    sub = v;
                                },
                                Err(e) => {
                                    tracing::error!("Failed to reconnect webdata3 channel: {}", e);
                                    tokio::time::sleep(Duration::from_secs(10)).await; // retry in 10s
                                }
                            };
                            continue; // fetch perp ctxs in next run
                        }
                    };

                    // Only update if at least 10 seconds have passed since last update
                    if last_perp_update.elapsed() >= PERP_UPDATE_INTERVAL {
                        let global_data = get_global_ctxs_data().await;
                        let mut data = global_data.write().await;
                        tracing::info!("hyperliquid dexs: {:?}", perp_dex_states.iter().map(|(dex, _)| dex).collect::<Vec<_>>());
                        data.perp_ctxs = perp_dex_states;
                        last_perp_update = Instant::now();
                        tracing::debug!("Updated perp dex states successfully");
                    } else {
                        tracing::trace!("Skipped perp dex states update (throttled)");
                    }
                }
            }
        }
    });

    Ok(h)
}

async fn connect_and_sub_webdata3(
    ws_client: &mut WsClient,
) -> anyhow::Result<Subscription<AllDexsAssetCtxs>> {
    ws_client.connect().await?;
    let sub = ws_client.subscribe(AllDexsAssetCtxsSubscription).await?;
    Ok(sub)
}

pub async fn get_global_ctxs() -> GlobalCtxsData {
    let global_data = get_global_ctxs_data().await;
    let data = global_data.read().await;
    data.clone()
}

/// Get a copy of the current perp contexts
pub async fn get_perp_ctxs() -> PerpsMetaAndAssetCtxs {
    let global_data = get_global_ctxs_data().await;
    let data = global_data.read().await;
    data.get_perp_meta_ctxs()
}

/// Get a copy of the current spot contexts
pub async fn get_spot_ctxs() -> SpotMetaAndAssetCtxs {
    let global_data = get_global_ctxs_data().await;
    let data = global_data.read().await;
    data.spot_ctxs.clone()
}

/// Get both contexts at once
pub async fn get_both_ctxs() -> (PerpsMetaAndAssetCtxs, SpotMetaAndAssetCtxs) {
    let global_data = get_global_ctxs_data().await;
    let data = global_data.read().await;
    (data.get_perp_meta_ctxs(), data.spot_ctxs.clone())
}

#[cfg(test)]
mod tests {
    use satrin_core::tracing::setup_tracing;

    use super::*;

    #[tokio::test]
    async fn test_initialize_global_ctxs() {
        dotenv::dotenv().ok();
        setup_tracing();
        initialize_global_ctxs().await.unwrap();

        let h = spawn_global_ctxs_updater().await.unwrap();

        tokio::time::sleep(Duration::from_secs(30)).await; // wait for 30s to get ctxs
        let ctxs = get_perp_ctxs().await;
        tracing::info!("#meta = {}, #ctxs = {}", ctxs.meta.universe.len(), ctxs.asset_ctxs.len());

        h.abort();
    }

    #[tokio::test]
    async fn test_sort_by_dex_alignment() {
        dotenv::dotenv().ok();
        setup_tracing();
        initialize_global_ctxs().await.unwrap();

        tokio::time::sleep(Duration::from_secs(5)).await; // wait for initial data

        let global_data = get_global_ctxs().await;

        // Print raw data before sort
        println!("\n=== Raw perp_universes (before sort) ===");
        for (i, dex_universes) in global_data.perp_universes.iter().enumerate() {
            let dex_name = dex_universes.first().map(|u| u.get_dex_name()).unwrap_or("unknown");
            println!(
                "perp_universes[{}]: dex={}, count={}, first_3={:?}",
                i,
                dex_name,
                dex_universes.len(),
                dex_universes.iter().take(3).map(|u| &u.name).collect::<Vec<_>>()
            );
        }

        println!("\n=== Raw perp_ctxs (before sort) ===");
        for (i, (dex_name, ctxs)) in global_data.perp_ctxs.iter().enumerate() {
            println!(
                "perp_ctxs[{}]: dex={}, count={}, first_3_prices={:?}",
                i,
                dex_name,
                ctxs.len(),
                ctxs.iter().take(3).map(|c| &c.mark_px).collect::<Vec<_>>()
            );
        }

        // Now test the sorted result
        let ctxs = global_data.get_perp_meta_ctxs();

        println!("\n=== After sort_by_dex ===");
        println!(
            "universe.len = {}, asset_ctxs.len = {}",
            ctxs.meta.universe.len(),
            ctxs.asset_ctxs.len()
        );

        // Check first 50 items for alignment
        println!("\n=== Checking alignment (first 50) ===");
        for i in 0..50.min(ctxs.meta.universe.len()) {
            let universe = &ctxs.meta.universe[i];
            let asset_ctx = ctxs.asset_ctxs.get(i);
            println!(
                "[{}] universe.name={}, asset_ctx.mark_px={:?}",
                i,
                universe.name,
                asset_ctx.map(|c| &c.mark_px)
            );
        }

        // Check BTC specifically (should be around idx 42 based on earlier logs)
        println!("\n=== Checking BTC specifically ===");
        if let Some(btc_idx) = ctxs.meta.universe.iter().position(|u| u.name == "BTC") {
            let btc_universe = &ctxs.meta.universe[btc_idx];
            let btc_ctx = ctxs.asset_ctxs.get(btc_idx);
            println!(
                "BTC at idx {}: universe.name={}, asset_ctx.mark_px={:?}",
                btc_idx,
                btc_universe.name,
                btc_ctx.map(|c| &c.mark_px)
            );
        }
    }
}
