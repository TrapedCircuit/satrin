use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TxDetails {
    pub time: i64,
    pub user: String,
    pub action: TxAction,
    pub block: u64,
    pub hash: String,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TxAction {
    #[serde(rename = "type")]
    pub type_: String,
    #[serde(flatten)]
    pub additional_fields: HashMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockDetails {
    pub block_time: u64,
    pub hash: String,
    pub height: u64,
    pub num_txs: u64,
    pub proposer: Option<String>,
    pub txs: Vec<TxDetails>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsBlockDetails {
    pub block_time: u64,
    pub hash: String,
    pub height: u64,
    pub num_txs: u64,
    pub proposer: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockDetailsResponse {
    #[serde(rename = "blockDetails")]
    pub block_details: BlockDetails,
}
