use serde::{Deserialize, Serialize};

use super::super::info::response::PerpAssetCtx;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AllDexsAssetCtxs {
    pub ctxs: Vec<(String, Vec<PerpAssetCtx>)>,
}

impl AllDexsAssetCtxs {
    pub fn correct_dex_name(&mut self) {
        // rename "" to "hyperliquid" (legacy perps)
        if let Some((dex, _)) = self.ctxs.iter_mut().find(|(dex, _)| dex.is_empty()) {
            *dex = "hyperliquid".to_string();
        }
    }
}
