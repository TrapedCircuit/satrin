use alloy::primitives::keccak256;
use bigdecimal::BigDecimal;
use satrin_core::{
    schema::network::{Exchanges, Networks, hyperliquid::HyperCore},
    types::{
        Network,
        activity::{
            DepositEvent, PerpTradeEvent, StakeEvent, TradeEvent, TransferEvent, UnstakeEvent,
            UpdateLeverageEvent, UserActivity, UserActivityEvent, VaultCreateEvent,
            VaultDepositEvent, VaultWithdrawEvent, WithdrawEvent,
        },
        perp::MarginMode,
    },
};
use serde_json::{Value, json};

use crate::types::block::{
    fill::EventData,
    misc::{LedgerDelta, MiscEvent},
};

fn gen_id(user: &str, ts: i64, extra: &str) -> String {
    let mut b = Vec::with_capacity(64);
    b.extend_from_slice(HyperCore::CHAIN_NAME.as_bytes());
    b.extend_from_slice(user.as_bytes());
    b.extend_from_slice(&ts.to_be_bytes());
    b.extend_from_slice(extra.as_bytes());
    alloy::hex::encode(keccak256(&b))
}

fn make_activity(
    id: String,
    user: &str,
    ts: i64,
    tx_hash: Option<String>,
    event: UserActivityEvent,
    original: Value,
) -> UserActivity {
    UserActivity {
        id,
        user_address: user.to_string().to_lowercase(),
        tx_hash,
        network: Networks::HyperCore,
        exchange: Some(Exchanges::HyperLiquid),
        created_at: ts,
        event,
        original_event: original,
    }
}

fn bd(v: f64) -> BigDecimal {
    BigDecimal::try_from(v).unwrap_or_default()
}

impl MiscEvent {
    pub fn to_activity(&self, user: &str, delta: &LedgerDelta) -> Option<UserActivity> {
        let ts = self.time.and_utc().timestamp_millis();
        let h = &self.hash;

        let evt = match delta {
            LedgerDelta::Deposit(d) => UserActivityEvent::Deposit(DepositEvent {
                tx_hash: h.clone(),
                token: "USDC".into(),
                amount: bd(d.usdc),
            }),
            LedgerDelta::Withdraw(w) => UserActivityEvent::Withdraw(WithdrawEvent {
                tx_hash: h.clone(),
                token: "USDC".into(),
                amount: bd(w.usdc),
            }),
            LedgerDelta::InternalTransfer(t) => UserActivityEvent::Transfer(TransferEvent {
                tx_hash: h.clone(),
                token: "USDC".into(),
                amount: bd(t.usdc),
                from: t.user.clone(),
                to: t.destination.clone(),
            }),
            LedgerDelta::SubAccountTransfer(t) => UserActivityEvent::Transfer(TransferEvent {
                tx_hash: h.clone(),
                token: "USDC".into(),
                amount: bd(t.usdc),
                from: t.user.clone(),
                to: t.destination.clone(),
            }),
            LedgerDelta::SpotTransfer(t) => UserActivityEvent::Transfer(TransferEvent {
                tx_hash: h.clone(),
                token: t.token.clone(),
                amount: bd(t.amount),
                from: t.user.clone(),
                to: t.destination.clone(),
            }),
            LedgerDelta::AccountClassTransfer(t) => UserActivityEvent::Transfer(TransferEvent {
                tx_hash: h.clone(),
                token: "USDC".into(),
                amount: bd(t.usdc),
                from: user.into(),
                to: user.into(),
            }),
            LedgerDelta::VaultCreate(v) => UserActivityEvent::VaultCreate(VaultCreateEvent {
                tx_hash: h.clone(),
                vault: v.vault.clone(),
            }),
            LedgerDelta::VaultDeposit(v) => UserActivityEvent::VaultDeposit(VaultDepositEvent {
                tx_hash: h.clone(),
                vault: v.vault.clone(),
                token: "USDC".into(),
                amount: bd(v.usdc),
            }),
            LedgerDelta::VaultWithdraw(v) => UserActivityEvent::VaultWithdraw(VaultWithdrawEvent {
                tx_hash: h.clone(),
                vault: v.vault.clone(),
                token: "USDC".into(),
                amount: bd(v.net_withdrawn_usd),
            }),
            LedgerDelta::VaultDistribution(v) => {
                UserActivityEvent::VaultWithdraw(VaultWithdrawEvent {
                    tx_hash: h.clone(),
                    vault: v.vault.clone(),
                    token: "USDC".into(),
                    amount: bd(v.usdc),
                })
            }
            LedgerDelta::VaultLeaderCommission(v) => {
                UserActivityEvent::VaultWithdraw(VaultWithdrawEvent {
                    tx_hash: h.clone(),
                    vault: String::new(),
                    token: "USDC".into(),
                    amount: bd(v.usdc),
                })
            }
            _ => return None,
        };

        let original = serde_json::to_value(self).unwrap_or_default();
        Some(make_activity(gen_id(user, ts, h), user, ts, Some(h.clone()), evt, original))
    }

    pub fn delegation_to_activity(
        &self,
        user: &str,
        amount: f64,
        is_undelegate: bool,
    ) -> UserActivity {
        let ts = self.time.and_utc().timestamp_millis();
        let h = &self.hash;

        let evt = if is_undelegate {
            UserActivityEvent::Unstake(UnstakeEvent {
                tx_hash: h.clone(),
                token: "HYPE".into(),
                amount: bd(amount),
            })
        } else {
            UserActivityEvent::Stake(StakeEvent {
                tx_hash: h.clone(),
                token: "HYPE".into(),
                amount: bd(amount),
            })
        };

        let original = serde_json::to_value(self).unwrap_or_default();
        make_activity(gen_id(user, ts, h), user, ts, Some(h.clone()), evt, original)
    }
}

impl EventData {
    pub fn to_activity(&self, user: &str, leverage: Option<u8>, is_spot: bool) -> UserActivity {
        let evt = if is_spot {
            UserActivityEvent::Trade(TradeEvent {
                tx_hash: self.hash.clone(),
                pool_id: self.coin.clone(),
                base: self.coin.clone(),
                quote: "USDC".into(),
                side: self.side.into(),
                px: self.px.clone(),
                sz: self.sz.clone(),
                fee: self.fee.clone(),
            })
        } else {
            UserActivityEvent::PerpTrade(PerpTradeEvent {
                tx_hash: self.hash.clone(),
                perp_id: self.coin.clone(),
                base: self.coin.clone(),
                quote: "USDC".into(),
                side: self.side.into(),
                px: self.px.clone(),
                sz: self.sz.clone(),
                leverage,
                dir: Some(self.dir.clone()),
                fee: self.fee.clone(),
            })
        };

        let user = user.to_lowercase();
        let original = serde_json::to_value(self).unwrap_or_default();
        make_activity(
            gen_id(&user, self.time, &self.tid.to_string()),
            &user,
            self.time,
            Some(self.hash.clone()),
            evt,
            original,
        )
    }
}

pub fn update_leverage_activity(
    user: &str,
    ts: i64,
    symbol: &str,
    leverage: u8,
    is_cross: bool,
) -> UserActivity {
    let evt = UserActivityEvent::UpdateLeverage(UpdateLeverageEvent {
        tx_hash: String::new(),
        perp_id: symbol.into(),
        leverage,
        margin_mode: if is_cross { MarginMode::Cross } else { MarginMode::Isolated },
    });
    let user = user.to_lowercase();

    let original = json!({
        "symbol": symbol,
        "leverage": leverage,
        "is_cross": is_cross,
    });

    make_activity(
        gen_id(&user, ts, &format!("{symbol}_{leverage}_{is_cross}")),
        &user,
        ts,
        None, // update_leverage doesn't have tx_hash
        evt,
        original,
    )
}
