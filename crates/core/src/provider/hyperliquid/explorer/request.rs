use crate::provider::hyperliquid::{explorer::response::BlockDetailsResponse, types::HLRequest};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct BlockDetailsRequest {
    pub height: u64,
}

impl HLRequest for BlockDetailsRequest {
    type Response = BlockDetailsResponse;

    fn to_request(self) -> Value {
        json!({ "type": "blockDetails", "height": self.height })
    }
}
