use serde::{Deserialize, Serialize};

/// Lighter API Response Wrapper
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LighterResponse<T> {
    pub code: i32,
    #[serde(flatten)]
    pub data: T,
}

// ==================== Account Inactive Orders ====================

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AccountInactiveOrdersData {
    pub next_cursor: Option<String>,
    pub orders: Vec<Order>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Order {
    pub order_index: i64,
    pub client_order_index: i64,
    pub order_id: String,
    pub client_order_id: String,
    pub market_index: i32,
    pub owner_account_index: i64,
    pub initial_base_amount: String,
    pub price: String,
    pub nonce: i64,
    pub remaining_base_amount: String,
    pub is_ask: bool,
    pub base_size: i64,
    pub base_price: i64,
    pub filled_base_amount: String,
    pub filled_quote_amount: String,
    pub side: String,
    #[serde(rename = "type")]
    pub order_type: String,
    pub time_in_force: String,
    pub reduce_only: bool,
    pub trigger_price: String,
    pub order_expiry: i64,
    pub status: String,
    pub trigger_status: String,
    pub trigger_time: i64,
    pub parent_order_index: i64,
    pub parent_order_id: String,
    pub to_trigger_order_id_0: String,
    pub to_trigger_order_id_1: String,
    pub to_cancel_order_id_0: String,
    pub block_height: i64,
    pub timestamp: i64,
    pub created_at: i64,
    pub updated_at: i64,
}

pub type AccountInactiveOrdersResponse = LighterResponse<AccountInactiveOrdersData>;

// ==================== Deposit History ====================

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DepositHistoryData {
    pub deposits: Vec<Deposit>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Deposit {
    pub id: String,
    pub amount: String,
    pub timestamp: i64,
    pub status: String,
    pub l1_tx_hash: String,
}

type DepositHistoryResponse = LighterResponse<DepositHistoryData>;

// ==================== Withdraw History ====================

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WithdrawHistoryData {
    pub withdraws: Vec<Withdraw>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Withdraw {
    pub id: String,
    pub amount: String,
    pub timestamp: i64,
    pub status: String,
    #[serde(rename = "type")]
    pub withdraw_type: String,
    pub l1_tx_hash: String,
}

type WithdrawHistoryResponse = LighterResponse<WithdrawHistoryData>;

// ==================== Transfer History ====================

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TransferHistoryData {
    pub transfers: Vec<Transfer>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transfer {
    pub id: String,
    pub amount: String,
    pub timestamp: i64,
    #[serde(rename = "type")]
    pub r#type: String,
    pub from_l1_address: String,
    pub to_l1_address: String,
    pub from_account_index: i64,
    pub to_account_index: i64,
    pub tx_hash: String,
}

type TransferHistoryResponse = LighterResponse<TransferHistoryData>;

/// {"AccountIndex":253489,"ApiKeyIndex":0,"MarketIndex":0,"InitialMarginFraction":625,"MarginMode":
/// 0,"ExpiredAt":1764248056843,"Nonce":72,"Sig":"bKd+lMuYUlJ84zw/pQGz/
/// UwpDFAS5m9MDlGLl6eSiADsW23M0ksbEC/dOxTVCX3VCygrO3BJzbXXXFuvRiPe2YzYCT4o7s9D7tNoZxvds2o="}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarginChange {
    pub account_index: i64,
    pub api_key_index: i64,
    pub market_index: i64,
    // leverage = 10000 / initial_margin_fraction
    pub initial_margin_fraction: i64,
    pub margin_mode: i64,
    pub expired_at: i64,
    pub nonce: i64,
    pub sig: String,
}

pub trait LighterActivity {
    fn primary_key(&self) -> String;
}

impl LighterActivity for Order {
    fn primary_key(&self) -> String {
        format!("order_{}", self.order_id)
    }
}

impl LighterActivity for Deposit {
    fn primary_key(&self) -> String {
        format!("deposit_{}", self.id)
    }
}

impl LighterActivity for Withdraw {
    fn primary_key(&self) -> String {
        format!("withdraw_{}", self.id)
    }
}

impl LighterActivity for Transfer {
    fn primary_key(&self) -> String {
        format!("transfer_{}", self.id)
    }
}

impl LighterActivity for MarginChange {
    fn primary_key(&self) -> String {
        format!("margin_change_{}", self.sig)
    }
}

// ==================== Combined Activity Data ====================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LighterActivityData {
    pub orders: Vec<Order>,
    pub deposits: Vec<Deposit>,
    pub withdraws: Vec<Withdraw>,
    pub transfers: Vec<Transfer>,
    pub margin_changes: Vec<MarginChange>,
}
