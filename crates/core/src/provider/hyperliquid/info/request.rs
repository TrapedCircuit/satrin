use serde::Serialize;
use serde_json::{Value, json};

use super::response::{
    AllMids, PerpsMeta, PerpsMetaAndAssetCtxs, SpotMeta, SpotMetaAndAssetCtxs, TokenDetails,
};
use crate::provider::hyperliquid::types::HLRequest;

/// Request for spot metadata and asset contexts
#[derive(Debug, Clone, Serialize)]
pub struct SpotMetaAndAssetCtxsRequest;

impl HLRequest for SpotMetaAndAssetCtxsRequest {
    type Response = SpotMetaAndAssetCtxs;

    fn to_request(self) -> Value {
        json!({ "type": "spotMetaAndAssetCtxs" })
    }
}

/// Request for spot metadata only
#[derive(Debug, Clone, Serialize)]
pub struct SpotMetaRequest;

impl HLRequest for SpotMetaRequest {
    type Response = SpotMeta;

    fn to_request(self) -> Value {
        json!({ "type": "spotMeta" })
    }
}

/// Request for token details by token ID
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenDetailsRequest {
    pub token_id: String,
}

impl TokenDetailsRequest {
    pub fn new(token_id: impl Into<String>) -> Self {
        Self { token_id: token_id.into() }
    }
}

impl HLRequest for TokenDetailsRequest {
    type Response = TokenDetails;

    fn to_request(self) -> Value {
        json!({ "type": "tokenDetails", "tokenId": self.token_id })
    }
}

/// Request for perps metadata and asset contexts
#[derive(Debug, Clone, Serialize)]
pub struct PerpsMetaAndAssetCtxsRequest;

impl HLRequest for PerpsMetaAndAssetCtxsRequest {
    type Response = PerpsMetaAndAssetCtxs;

    fn to_request(self) -> Value {
        json!({ "type": "metaAndAssetCtxs" })
    }
}

/// Request for perps metadata only
#[derive(Debug, Clone, Serialize)]
pub struct PerpsMetaRequest;

impl HLRequest for PerpsMetaRequest {
    type Response = PerpsMeta;

    fn to_request(self) -> Value {
        json!({ "type": "meta" })
    }
}

/// Request for all perp metas (across all dexes)
#[derive(Debug, Clone, Serialize)]
pub struct AllPerpMetasRequest;

impl HLRequest for AllPerpMetasRequest {
    type Response = Vec<PerpsMeta>;

    fn to_request(self) -> Value {
        json!({ "type": "allPerpMetas" })
    }
}

/// Request for all mid prices
#[derive(Debug, Clone, Serialize)]
pub struct AllMidsRequest;

impl HLRequest for AllMidsRequest {
    type Response = AllMids;

    fn to_request(self) -> Value {
        json!({ "type": "allMids" })
    }
}
