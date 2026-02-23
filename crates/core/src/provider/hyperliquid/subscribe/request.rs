use serde::Serialize;
use serde_json::{Value, json};

use super::response::AllDexsAssetCtxs;
use crate::provider::hyperliquid::types::HLSubscription;

/// Subscribe to WebData3 (allDexsAssetCtxs) - all perp asset contexts across dexes
#[derive(Debug, Clone, Serialize)]
pub struct AllDexsAssetCtxsSubscription;

impl HLSubscription for AllDexsAssetCtxsSubscription {
    type Message = AllDexsAssetCtxs;

    fn channel() -> &'static str {
        "allDexsAssetCtxs"
    }

    fn to_subscription(&self) -> Value {
        json!({ "method": "subscribe", "subscription": { "type": "allDexsAssetCtxs" } })
    }
}
