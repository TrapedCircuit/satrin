use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateLeverage {
    #[serde(rename = "type")]
    pub ty: String,
    // asset index
    pub asset: u64,
    // is cross
    pub is_cross: bool,
    // leverage
    pub leverage: u16,
}
