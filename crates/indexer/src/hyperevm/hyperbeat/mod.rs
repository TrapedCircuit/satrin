use std::{collections::HashMap, sync::Arc};

use alloy::{
    primitives::{Address, U256},
    rpc::types::{Log, TransactionReceipt},
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::json;
use satrin_core::{
    clickhouse::{SpotPosition, SpotState},
    hyperevm::erc20::IERC20::{self},
    kafka::{KafkaProducer, topics::wallet_activity_events::WalletActivityEventsMsg},
    postgres::{Chain, EventType, VaultType, indexer::wallet_activity_event::WalletActivityEvent},
};

use crate::{
    hyperevm::{
        hyperbeat::{
            erc4626::{ERC4626Vault, IERC4626},
            hb_vault::{HBVault, IDepositVault, IRedemptionVault},
        },
        utils::{get_hypercore_client, get_provider, to_ui_amount},
    },
    portfolio::{PortfolioEvent, PortfolioTx},
};

pub mod erc4626;
pub mod hb_vault;

pub struct HyperBeatInner {
    pub vaults: Vec<Box<dyn HyperBeatVault>>,
}

#[derive(Clone)]
pub struct HyperBeat {
    pub inner: Arc<HyperBeatInner>,
    pub portfolio_tx: PortfolioTx,
}

impl HyperBeat {
    pub fn new(vaults: Vec<Box<dyn HyperBeatVault>>, portfolio_tx: PortfolioTx) -> Self {
        Self { inner: Arc::new(HyperBeatInner { vaults }), portfolio_tx }
    }

    pub async fn all(portfolio_tx: PortfolioTx) -> anyhow::Result<Self> {
        let hb_vaults: Vec<Box<dyn HyperBeatVault>> = vec![
            Box::new(HBVault::hyperbeat_usdt().await?),
            Box::new(HBVault::ventuals_vlp().await?),
            Box::new(HBVault::dn_hype().await?),
            Box::new(HBVault::hyperbeat_usdc().await?),
            Box::new(HBVault::hyperbeat_lst_hype().await?),
            Box::new(HBVault::dn_pump().await?),
            Box::new(HBVault::hyperbeat_xaut().await?),
            Box::new(HBVault::liquid_hype().await?),
        ];

        let erc4626_vaults: Vec<Box<dyn HyperBeatVault>> = vec![
            Box::new(ERC4626Vault::hyperbeat_ultra_hype().await?),
            Box::new(ERC4626Vault::hyperbeat_ultra_ubtc().await?),
        ];

        let vaults = hb_vaults.into_iter().chain(erc4626_vaults.into_iter()).collect();

        Ok(Self { inner: Arc::new(HyperBeatInner { vaults }), portfolio_tx })
    }

    pub async fn handle_log(&self, log: &Log) -> anyhow::Result<Option<HBEvent>> {
        for vault in self.inner.vaults.iter() {
            if vault.belongs_to(&log.address()) {
                let event = vault.handle_log(log).await?;
                if let Some(event) = event {
                    let owner = event.user;
                    let balance = vault.get_share_balance(&owner).await?;
                    let px = vault.get_share_px().await?;
                    let decimal = event.vault_metadata.share_token_decimals;

                    // TODO(ethan): need to track net deposit
                    let spot_state = SpotState::new(
                        Chain::HyperEvm,
                        vault.share_token().to_string(),
                        decimal,
                        true,
                        px,
                    );

                    let spot_position = SpotPosition::new(
                        Chain::HyperEvm,
                        vault.share_token().to_string(),
                        owner.to_string().to_lowercase(),
                        balance,
                        decimal,
                        0.0,
                    );

                    self.portfolio_tx
                        .send(vec![
                            PortfolioEvent::TokenUpdate(spot_state),
                            PortfolioEvent::PositionUpdate(spot_position),
                        ])
                        .await?;

                    return Ok(Some(event));
                }
            }
        }
        Ok(None)
    }

    pub async fn handle_receipts(
        &self,
        block_number: u64,
        block_timestamp: u64,
        receipts: &[TransactionReceipt],
    ) -> anyhow::Result<()> {
        let mut notify_events: HashMap<Address, Vec<HBEvent>> = HashMap::new();
        for receipt in receipts {
            for log in receipt.logs() {
                let event = self.handle_log(&log).await?;
                if let Some(event) = event {
                    let owner = event.user;
                    notify_events.entry(owner).or_default().push(event);
                }
            }
        }

        tokio::spawn(async move {
            if let Err(e) =
                Self::notify_wallet_activity_events(block_number, block_timestamp, notify_events)
                    .await
            {
                tracing::error!("notify wallet activity events failed: {:?}", e);
            }
        });
        Ok(())
    }

    pub async fn notify_wallet_activity_events(
        block_number: u64,
        block_timestamp: u64,
        hb_events: HashMap<Address, Vec<HBEvent>>,
    ) -> anyhow::Result<()> {
        let kafka = KafkaProducer::get();
        let length = hb_events.len();
        for (owner, events) in hb_events {
            let activity_events = events
                .into_iter()
                .map(|event| event.into_activity_event((block_timestamp * 1000) as i64))
                .collect::<Result<Vec<WalletActivityEvent>, anyhow::Error>>()?;
            kafka
                .send::<WalletActivityEventsMsg>(&WalletActivityEventsMsg {
                    chain: Chain::HyperEvm,
                    wallet_address: owner.to_string().to_lowercase(),
                    events: activity_events,
                })
                .await?;
        }
        if length > 0 {
            tracing::info!("notified {} wallet activity events in block {}", length, block_number);
        }
        Ok(())
    }
}

#[async_trait]
pub trait HyperBeatVault: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    async fn handle_log(&self, log: &Log) -> anyhow::Result<Option<HBEvent>>;

    async fn get_share_px(&self) -> anyhow::Result<f64> {
        let asset_erc20 = IERC20::new(self.asset_token(), get_provider());
        let symbol = asset_erc20.symbol().call().await?;

        let universe_name = match symbol.as_str() {
            "USD₮0" => {
                let one_share = U256::from(10).pow(U256::from(self.share_decimals()));
                let asset_amount = self.convert_to_asset(one_share, self.asset_token()).await?;
                let asset_amount_ui = to_ui_amount(asset_amount, self.asset_decimals());

                return Ok(asset_amount_ui * 1.0);
            }
            "USDC" => {
                let one_share = U256::from(10).pow(U256::from(self.share_decimals()));
                let asset_amount = self.convert_to_asset(one_share, self.asset_token()).await?;
                let asset_amount_ui = to_ui_amount(asset_amount, self.asset_decimals());

                return Ok(asset_amount_ui * 1.0);
            }
            "UBTC" => "@142",
            "HYPE" => "@107",
            "XAUt0" => "@182",
            "WHYPE" => "@107",
            _ => return Err(anyhow::anyhow!("Unknown asset name: {}", symbol)),
        };

        let hypercore_client = get_hypercore_client();
        let all_mids = hypercore_client.get_all_mids().await?;

        let mid = all_mids.get_mid(universe_name);
        if let Some(mid) = mid {
            let one_share = U256::from(10).pow(U256::from(self.share_decimals()));
            let asset_amount = self.convert_to_asset(one_share, self.asset_token()).await?;
            let asset_amount_ui = to_ui_amount(asset_amount, self.asset_decimals());

            return Ok(asset_amount_ui * mid);
        }

        return Err(anyhow::anyhow!("Unknown universe name: {}", universe_name));
    }

    async fn convert_to_asset(&self, shares: U256, token_out: Address) -> anyhow::Result<U256>;

    async fn get_share_balance(&self, user: &Address) -> anyhow::Result<f64> {
        let ierc20 = IERC20::new(self.share_token(), get_provider());

        let balance = ierc20.balanceOf(*user).call().await?;
        let decimals = ierc20.decimals().call().await?;

        let ui_balance = to_ui_amount(balance, decimals);
        Ok(ui_balance)
    }

    fn share_token(&self) -> Address;

    fn share_decimals(&self) -> u8;

    fn asset_token(&self) -> Address;

    fn asset_decimals(&self) -> u8;

    fn belongs_to(&self, address: &Address) -> bool;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum HBEventInner {
    IERC4626(IERC4626::IERC4626Events),
    HBDepositVault(IDepositVault::IDepositVaultEvents),
    HBRedemptionVault(IRedemptionVault::IRedemptionVaultEvents),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HBEvent {
    pub user: Address,
    pub event: HBEventInner,
    pub vault_metadata: VaultMetadata,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultMetadata {
    pub vault: Address,
    pub vault_type: VaultType,
    pub vault_name: String,
    pub share_token: Address,
    pub share_token_decimals: u8,
    pub share_token_symbol: String,
    pub asset_token: Address,
    pub asset_token_decimals: u8,
    pub asset_token_symbol: String,
}

impl HBEvent {
    pub fn is_deposit(&self) -> bool {
        match self.event {
            HBEventInner::IERC4626(ref event) => match event {
                IERC4626::IERC4626Events::Deposit(..) => true,
                _ => false,
            },
            HBEventInner::HBDepositVault(ref event) => match event {
                IDepositVault::IDepositVaultEvents::DepositInstant(..) => true,
                IDepositVault::IDepositVaultEvents::DepositRequest(..) => true,
                _ => false,
            },
            _ => false,
        }
    }

    pub fn is_withdraw(&self) -> bool {
        match self.event {
            HBEventInner::IERC4626(ref event) => match event {
                IERC4626::IERC4626Events::Withdraw(..) => true,
                IERC4626::IERC4626Events::WithdrawalRequested(..) => true,
                _ => false,
            },
            HBEventInner::HBRedemptionVault(ref event) => match event {
                IRedemptionVault::IRedemptionVaultEvents::RedeemInstant(..) => true,
                IRedemptionVault::IRedemptionVaultEvents::RedeemRequest(..) => true,
                _ => false,
            },
            _ => false,
        }
    }

    pub fn into_activity_event(self, block_timestamp: i64) -> anyhow::Result<WalletActivityEvent> {
        let e = match self.event {
            HBEventInner::IERC4626(ref event) => match event {
                IERC4626::IERC4626Events::Deposit(deposit) => WalletActivityEvent::new(
                    Chain::HyperEvm,
                    self.user.to_string().to_lowercase(),
                    block_timestamp,
                    EventType::VaultDeposit,
                    json!({
                        "event": deposit,
                        "vault_metadata": self.vault_metadata,
                    }),
                ),
                IERC4626::IERC4626Events::Withdraw(withdraw) => WalletActivityEvent::new(
                    Chain::HyperEvm,
                    self.user.to_string().to_lowercase(),
                    block_timestamp,
                    EventType::VaultWithdraw,
                    json!({
                        "event": withdraw,
                        "vault_metadata": self.vault_metadata,
                    }),
                ),
                IERC4626::IERC4626Events::WithdrawalRequested(withdrawal_requested) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultWithdrawalRequested,
                        json!({
                            "event": withdrawal_requested,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
                IERC4626::IERC4626Events::WithdrawalProcessed(withdrawal_processed) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultWithdrawalProcessed,
                        json!({
                            "event": withdrawal_processed,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
            },
            HBEventInner::HBDepositVault(ref event) => match event {
                IDepositVault::IDepositVaultEvents::DepositInstant(deposit_instant) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultDeposit,
                        json!({
                            "event": deposit_instant,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
                IDepositVault::IDepositVaultEvents::DepositRequest(deposit_request) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultDepositRequested,
                        json!({
                            "event": deposit_request,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
                IDepositVault::IDepositVaultEvents::ApproveRequest(approve_request) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultDepositProcessed,
                        json!({
                            "event": approve_request,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
                IDepositVault::IDepositVaultEvents::SafeApproveRequest(safe_approve_request) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultDepositProcessed,
                        json!({
                            "event": safe_approve_request,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
                IDepositVault::IDepositVaultEvents::RejectRequest(reject_request) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultDepositRejected,
                        json!({
                            "event": reject_request,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
            },
            HBEventInner::HBRedemptionVault(ref event) => match event {
                IRedemptionVault::IRedemptionVaultEvents::RedeemInstant(redeem_instant) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultWithdraw,
                        json!({
                            "event": redeem_instant,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
                IRedemptionVault::IRedemptionVaultEvents::RedeemRequest(redeem_request) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultWithdrawalRequested,
                        json!({
                            "event": redeem_request,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
                IRedemptionVault::IRedemptionVaultEvents::ApproveRequest(approve_request) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultWithdrawalProcessed,
                        json!({
                            "event": approve_request,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
                IRedemptionVault::IRedemptionVaultEvents::SafeApproveRequest(
                    safe_approve_request,
                ) => WalletActivityEvent::new(
                    Chain::HyperEvm,
                    self.user.to_string().to_lowercase(),
                    block_timestamp,
                    EventType::VaultWithdrawalProcessed,
                    json!({
                        "event": safe_approve_request,
                        "vault_metadata": self.vault_metadata,
                    }),
                ),
                IRedemptionVault::IRedemptionVaultEvents::RejectRequest(reject_request) => {
                    WalletActivityEvent::new(
                        Chain::HyperEvm,
                        self.user.to_string().to_lowercase(),
                        block_timestamp,
                        EventType::VaultWithdrawalRejected,
                        json!({
                            "event": reject_request,
                            "vault_metadata": self.vault_metadata,
                        }),
                    )
                }
            },
        };

        Ok(e)
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    #[tokio::test]
    async fn test_get_all_asset_name() {
        dotenv::dotenv().ok();

        let (tx, _rx) = tokio::sync::mpsc::channel(100);

        let vaults = HyperBeat::all(tx).await.unwrap();

        let provider = get_provider();

        for v in vaults.inner.vaults.iter() {
            let erc = IERC20::new(v.asset_token(), provider);
            let name = erc.symbol().call().await.unwrap();
            println!("{}: {}", v.name(), name);
            let px = v.get_share_px().await.unwrap();
            println!("px: {}", px);
        }
    }

    #[tokio::test]
    async fn test_get_share_px() {
        dotenv::dotenv().ok();

        let vault = HBVault::hyperbeat_usdt().await.unwrap();
        let owner = Address::from_str("0x05747fc55e8156f2337a5e525f5c5818bd8f195f").unwrap();
        let balance = vault.get_share_balance(&owner).await.unwrap();
        let px = vault.get_share_px().await.unwrap();
        let decimal = vault.share_decimals();

        // TODO(ethan): need to track net deposit
        let spot_state =
            SpotState::new(Chain::HyperEvm, vault.share_token().to_string(), decimal, true, px);

        let spot_position = SpotPosition::new(
            Chain::HyperEvm,
            vault.share_token().to_string(),
            owner.to_string().to_lowercase(),
            balance,
            decimal,
            0.0,
        );

        println!("spot_state: {:?}", spot_state);
        println!("spot_position: {:?}", spot_position);
    }

    #[tokio::test]
    async fn test_handle_log() {
        dotenv::dotenv().ok();
    }
}
