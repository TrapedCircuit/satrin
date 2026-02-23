use crate::{
    schema::network::{Exchanges, Networks},
    types::{perp::MarginMode, trade::Side},
};
use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum UserActivityEventType {
    Trade,
    PerpTrade,
    Deposit,
    Withdraw,
    Transfer,
    Swap,
    UpdateLeverage,
    Liquidation,
    VaultCreate,
    VaultDeposit,
    VaultWithdraw,
    Stake,
    Unstake,
    Repay,
    Borrow,
    AddMargin,
}

impl UserActivityEventType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Trade => "trade",
            Self::PerpTrade => "perp_trade",
            Self::Deposit => "deposit",
            Self::Withdraw => "withdraw",
            Self::Transfer => "transfer",
            Self::Swap => "swap",
            Self::UpdateLeverage => "update_leverage",
            Self::Liquidation => "liquidation",
            Self::VaultCreate => "vault_create",
            Self::VaultDeposit => "vault_deposit",
            Self::VaultWithdraw => "vault_withdraw",
            Self::Stake => "stake",
            Self::Unstake => "unstake",
            Self::Repay => "repay",
            Self::Borrow => "borrow",
            Self::AddMargin => "add_margin",
        }
    }
}

#[derive(Debug, Clone)]
pub struct UserActivity {
    pub id: String,
    pub user_address: String,
    pub tx_hash: Option<String>,
    pub network: Networks,
    pub exchange: Option<Exchanges>,
    pub created_at: i64,
    pub event: UserActivityEvent,
    pub original_event: serde_json::Value,
}

/// 单token操作事件 (deposit, withdraw, stake, unstake, repay, borrow)
macro_rules! token_event {
    ($name:ident) => {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        pub struct $name {
            pub tx_hash: String,
            pub token: String,
            pub amount: BigDecimal,
        }
    };
}

token_event!(DepositEvent);
token_event!(WithdrawEvent);
token_event!(StakeEvent);
token_event!(UnstakeEvent);
token_event!(RepayEvent);
token_event!(BorrowEvent);

/// 交易事件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeEvent {
    pub tx_hash: String,
    pub pool_id: String,
    pub base: String,
    pub quote: String,
    pub side: Side,
    pub px: BigDecimal,
    pub sz: BigDecimal,
    pub fee: BigDecimal,
}

/// 永续合约交易事件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerpTradeEvent {
    pub tx_hash: String,
    pub perp_id: String,
    pub base: String,
    pub quote: String,
    pub side: Side,
    pub px: BigDecimal,
    pub sz: BigDecimal,
    pub leverage: Option<u8>,
    pub dir: Option<String>,
    pub fee: BigDecimal,
}

/// 转账事件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferEvent {
    pub tx_hash: String,
    pub token: String,
    pub amount: BigDecimal,
    pub from: String,
    pub to: String,
}

/// 兑换事件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SwapEvent {
    pub tx_hash: String,
    pub token_in: String,
    pub token_out: String,
    pub amount_in: BigDecimal,
    pub amount_out: BigDecimal,
}

/// 更新杠杆事件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateLeverageEvent {
    pub tx_hash: String,
    pub perp_id: String,
    pub leverage: u8,
    pub margin_mode: MarginMode,
}

/// 清算事件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiquidationEvent {
    pub tx_hash: String,
    pub perp_id: String,
    pub px: BigDecimal,
    pub sz: BigDecimal,
}

/// 创建金库事件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultCreateEvent {
    pub tx_hash: String,
    pub vault: String,
}

/// 金库操作事件 (deposit, withdraw)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultDepositEvent {
    pub tx_hash: String,
    pub vault: String,
    pub token: String,
    pub amount: BigDecimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultWithdrawEvent {
    pub tx_hash: String,
    pub vault: String,
    pub token: String,
    pub amount: BigDecimal,
}

/// 追加保证金事件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddMarginEvent {
    pub tx_hash: String,
    pub coin: String,
    pub amount: BigDecimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum UserActivityEvent {
    Trade(TradeEvent),
    PerpTrade(PerpTradeEvent),
    Deposit(DepositEvent),
    Withdraw(WithdrawEvent),
    Transfer(TransferEvent),
    Swap(SwapEvent),
    UpdateLeverage(UpdateLeverageEvent),
    Liquidation(LiquidationEvent),
    VaultCreate(VaultCreateEvent),
    VaultDeposit(VaultDepositEvent),
    VaultWithdraw(VaultWithdrawEvent),
    Stake(StakeEvent),
    Unstake(UnstakeEvent),
    Repay(RepayEvent),
    Borrow(BorrowEvent),
    AddMargin(AddMarginEvent),
}

impl UserActivityEvent {
    pub const fn event_type(&self) -> UserActivityEventType {
        match self {
            Self::Trade(_) => UserActivityEventType::Trade,
            Self::PerpTrade(_) => UserActivityEventType::PerpTrade,
            Self::Deposit(_) => UserActivityEventType::Deposit,
            Self::Withdraw(_) => UserActivityEventType::Withdraw,
            Self::Transfer(_) => UserActivityEventType::Transfer,
            Self::Swap(_) => UserActivityEventType::Swap,
            Self::UpdateLeverage(_) => UserActivityEventType::UpdateLeverage,
            Self::Liquidation(_) => UserActivityEventType::Liquidation,
            Self::VaultCreate(_) => UserActivityEventType::VaultCreate,
            Self::VaultDeposit(_) => UserActivityEventType::VaultDeposit,
            Self::VaultWithdraw(_) => UserActivityEventType::VaultWithdraw,
            Self::Stake(_) => UserActivityEventType::Stake,
            Self::Unstake(_) => UserActivityEventType::Unstake,
            Self::Repay(_) => UserActivityEventType::Repay,
            Self::Borrow(_) => UserActivityEventType::Borrow,
            Self::AddMargin(_) => UserActivityEventType::AddMargin,
        }
    }
}
