use std::collections::HashMap;

use satrin_core::provider::hyperliquid::info::response::{SpotAssetCtx, SpotToken};

use crate::global_ctxs::get_both_ctxs;

#[derive(Clone)]
pub struct SpotTokenMap {
    /// pool_name -> (token0, token1)
    pub by_pool: HashMap<String, (SpotToken, SpotToken)>,
    /// token_idx -> token
    pub by_token_idx: HashMap<usize, SpotToken>,
    /// token_idx/0 -> ctx
    /// if token1 is not 0, e.g: @207 = 150(HYPE)/268(USDT), we allow only
    /// one more hop like 268(USDT)/0(USDC)
    pub ctx_by_token_addr: HashMap<String, SpotAssetCtx>,
}

impl SpotTokenMap {
    // TODO(ethan): optimize this, realloc memory
    pub async fn fetch_by_global_ctxs() -> Self {
        let (_, spot_ctxs) = get_both_ctxs().await;

        let mut pool_token_map = HashMap::new();
        let mut token_idx_token_map = HashMap::new();
        let mut ctx_by_token_addr = HashMap::new();

        let meta = spot_ctxs.meta;
        let ctxs = spot_ctxs.asset_ctxs;
        for pool in meta.universe {
            let pool_idx = pool.index;
            let token_idx = pool.tokens[0];
            let token_info = match meta.tokens.get(token_idx) {
                Some(token_info) => token_info,
                _ => continue,
            };
            let token_idx1 = pool.tokens[1];
            let token_info1 = match meta.tokens.get(token_idx1) {
                Some(token_info) => token_info,
                _ => continue,
            };
            let ctx = match ctxs.get(pool_idx) {
                Some(ctx) => ctx,
                _ => continue,
            };
            pool_token_map.insert(pool.name.clone(), (token_info.clone(), token_info1.clone()));
            ctx_by_token_addr.insert(token_info.token_id.clone(), ctx.clone());
            token_idx_token_map.entry(token_idx).or_insert_with(|| token_info.clone());
            token_idx_token_map.entry(token_idx1).or_insert_with(|| token_info1.clone());
        }
        // 0: USDC
        let usdc = meta.tokens[0].clone();
        token_idx_token_map.insert(0, usdc);

        SpotTokenMap {
            by_pool: pool_token_map,
            by_token_idx: token_idx_token_map,
            ctx_by_token_addr,
        }
    }
}
