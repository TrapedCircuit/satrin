use serde::Serialize;
use serde_json::{Value, json};

use crate::provider::hyperliquid::{
    explorer::response::{TxDetails, WsBlockDetails},
    types::HLSubscription,
};

/// Subscribe to explorer blocks (returns blocks without txs details)
#[derive(Debug, Clone, Serialize)]
pub struct ExplorerBlockSubscription;

impl HLSubscription for ExplorerBlockSubscription {
    type Message = Vec<WsBlockDetails>;

    fn channel() -> &'static str {
        "explorerBlock"
    }

    fn to_subscription(&self) -> Value {
        json!({ "method": "subscribe", "subscription": { "type": "explorerBlock" } })
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ExplorerTxsSubscription;

impl HLSubscription for ExplorerTxsSubscription {
    type Message = Vec<TxDetails>;

    fn channel() -> &'static str {
        "explorerTxs"
    }

    fn to_subscription(&self) -> Value {
        json!({ "method": "subscribe", "subscription": { "type": "explorerTxs" } })
    }
}
