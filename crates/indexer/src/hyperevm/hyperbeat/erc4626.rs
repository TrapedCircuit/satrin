use std::str::FromStr;

use alloy::{
    primitives::{Address, U256},
    rpc::types::Log,
    sol,
    sol_types::SolEvent,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use satrin_core::{hyperevm::erc20::IERC20, postgres::VaultType};

use crate::hyperevm::{
    hyperbeat::{HBEvent, HBEventInner, HyperBeatVault, VaultMetadata},
    utils::{get_provider, u256_decimal_string},
};

sol!(
    #[sol(rpc)]
    #[derive(Debug, Serialize, Deserialize)]
    interface IERC4626 {
        event Deposit(
            address indexed sender,
            address indexed owner,
            #[serde(with = "u256_decimal_string")]
            uint256 assets,
            #[serde(with = "u256_decimal_string")]
            uint256 shares
        );

        event Withdraw(
            address indexed sender,
            address indexed receiver,
            address indexed owner,
            #[serde(with = "u256_decimal_string")]
            uint256 assets,
            #[serde(with = "u256_decimal_string")]
            uint256 shares
        );

        event WithdrawalRequested (
            address ownerAddr,
            address receiverAddr,
            #[serde(with = "u256_decimal_string")]
            uint256 shares,
            #[serde(with = "u256_decimal_string")]
            uint256 assets,
            #[serde(with = "u256_decimal_string")]
            uint256 fee,
            #[serde(with = "u256_decimal_string")]
            uint256 year,
            #[serde(with = "u256_decimal_string")]
            uint256 month,
            #[serde(with = "u256_decimal_string")]
            uint256 day
        );

        event WithdrawalProcessed(
            #[serde(with = "u256_decimal_string")]
            uint256 assetsAmount,
            #[serde(with = "u256_decimal_string")]
            uint256 processedOn,
            address receiverAddr,
            #[serde(with = "u256_decimal_string")]
            uint256 requestedOn,
            bool wasBlacklisted
        );

        function asset() external view returns (address assetTokenAddress);

        function totalAssets() external view returns (uint256 totalManagedAssets);

        function convertToShares(uint256 assets) external view returns (uint256 shares);

        function convertToAssets(uint256 shares) external view returns (uint256 assets);

        function maxDeposit(address receiver) external view returns (uint256 maxAssets);

        function previewDeposit(uint256 assets) external view returns (uint256 shares);

        function deposit(uint256 assets, address receiver) external returns (uint256 shares);

        function maxMint(address receiver) external view returns (uint256 maxShares);

        function previewMint(uint256 shares) external view returns (uint256 assets);

        function mint(uint256 shares, address receiver) external returns (uint256 assets);

        function maxWithdraw(address owner) external view returns (uint256 maxAssets);

        function previewWithdraw(uint256 assets) external view returns (uint256 shares);

        function withdraw(
            uint256 assets,
            address receiver,
            address owner
        ) external returns (uint256 shares);

        function maxRedeem(address owner) external view returns (uint256 maxShares);

        function previewRedeem(uint256 shares) external view returns (uint256 assets);

        function redeem(
            uint256 shares,
            address receiver,
            address owner
        ) external returns (uint256 assets);
    }
);

#[derive(Clone)]
pub struct ERC4626Vault {
    pub name: &'static str,
    pub vault: Address,
    pub asset: Address,
    pub asset_decimals: u8,
    pub share_decimals: u8,
    pub share_token_symbol: String,
    pub asset_token_symbol: String,
}

impl ERC4626Vault {
    pub fn new(
        name: &'static str,
        vault: Address,
        asset: Address,
        asset_decimals: u8,
        share_decimals: u8,
        share_token_symbol: String,
        asset_token_symbol: String,
    ) -> Self {
        Self {
            name,
            vault,
            asset,
            asset_decimals,
            share_decimals,
            share_token_symbol,
            asset_token_symbol,
        }
    }

    pub async fn hyperbeat_ultra_hype() -> anyhow::Result<Self> {
        let vault = Address::from_str("0x96C6cBB6251Ee1c257b2162ca0f39AA5Fa44B1FB")?;
        let provider = get_provider();
        let ierc4626 = IERC4626::new(vault, provider);
        let asset = ierc4626.asset().call().await?;
        let asset_erc20 = IERC20::new(asset, provider);
        let asset_decimals = asset_erc20.decimals().call().await?;
        let share_erc20 = IERC20::new(vault, provider);
        let share_decimals = share_erc20.decimals().call().await?;
        let share_token_symbol = share_erc20.symbol().call().await?;
        let asset_token_symbol = asset_erc20.symbol().call().await?;
        Ok(Self {
            name: "Hyperbeat Ultra HYPE",
            vault,
            asset,
            asset_decimals,
            share_decimals,
            share_token_symbol,
            asset_token_symbol,
        })
    }

    pub async fn hyperbeat_ultra_ubtc() -> anyhow::Result<Self> {
        let vault = Address::from_str("0xc061d38903b99aC12713B550C2CB44B221674F94")?;
        let provider = get_provider();
        let ierc4626 = IERC4626::new(vault, provider);
        let asset = ierc4626.asset().call().await?;
        let asset_erc20 = IERC20::new(asset, provider);
        let asset_decimals = asset_erc20.decimals().call().await?;
        let share_erc20 = IERC20::new(vault, provider);
        let share_decimals = share_erc20.decimals().call().await?;
        let share_token_symbol = share_erc20.symbol().call().await?;
        let asset_token_symbol = asset_erc20.symbol().call().await?;

        Ok(Self {
            name: "Hyperbeat Ultra UBTC",
            vault,
            asset,
            asset_decimals,
            share_decimals,
            share_token_symbol,
            asset_token_symbol,
        })
    }
}

#[async_trait]
impl HyperBeatVault for ERC4626Vault {
    fn name(&self) -> &'static str {
        self.name
    }

    fn share_token(&self) -> Address {
        self.vault
    }

    fn share_decimals(&self) -> u8 {
        self.share_decimals
    }

    fn asset_token(&self) -> Address {
        self.asset
    }

    fn asset_decimals(&self) -> u8 {
        self.asset_decimals
    }

    async fn convert_to_asset(&self, shares: U256, _token_out: Address) -> anyhow::Result<U256> {
        let ierc4626 = IERC4626::new(self.vault, get_provider());
        let assets = ierc4626.convertToAssets(shares).call().await?;
        Ok(assets)
    }

    async fn handle_log(&self, log: &Log) -> anyhow::Result<Option<HBEvent>> {
        let topic0 = log.topic0().ok_or(anyhow::anyhow!("topic0 not found"))?;

        let (owner, inner) = match (*topic0, log.address() == self.vault) {
            (IERC4626::Deposit::SIGNATURE_HASH, true) => {
                let event = log.log_decode::<IERC4626::Deposit>()?;
                let owner = event.inner.data.owner;
                let inner =
                    HBEventInner::IERC4626(IERC4626::IERC4626Events::Deposit(event.inner.data));
                (owner, inner)
            }
            (IERC4626::Withdraw::SIGNATURE_HASH, true) => {
                let event = log.log_decode::<IERC4626::Withdraw>()?;
                let owner = event.inner.data.receiver;
                let inner =
                    HBEventInner::IERC4626(IERC4626::IERC4626Events::Withdraw(event.inner.data));
                (owner, inner)
            }
            (IERC4626::WithdrawalRequested::SIGNATURE_HASH, true) => {
                let event = log.log_decode::<IERC4626::WithdrawalRequested>()?;
                let owner = event.inner.data.receiverAddr;
                let inner = HBEventInner::IERC4626(IERC4626::IERC4626Events::WithdrawalRequested(
                    event.inner.data,
                ));
                (owner, inner)
            }
            (IERC4626::WithdrawalProcessed::SIGNATURE_HASH, true) => {
                let event = log.log_decode::<IERC4626::WithdrawalProcessed>()?;
                let owner = event.inner.data.receiverAddr;
                let inner = HBEventInner::IERC4626(IERC4626::IERC4626Events::WithdrawalProcessed(
                    event.inner.data,
                ));
                (owner, inner)
            }
            _ => return Ok(None),
        };

        Ok(Some(HBEvent {
            user: owner,
            event: inner,
            vault_metadata: VaultMetadata {
                vault_type: VaultType::Hyperbeat,
                vault_name: self.name().to_string(),
                vault: self.vault,
                share_token: self.vault,
                share_token_decimals: self.share_decimals,
                asset_token: self.asset,
                asset_token_decimals: self.asset_decimals,
                share_token_symbol: self.share_token_symbol.clone(),
                asset_token_symbol: self.asset_token_symbol.clone(),
            },
        }))
    }

    fn belongs_to(&self, address: &Address) -> bool {
        address == &self.vault
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use alloy::{
        primitives::{TxHash, U256},
        providers::Provider,
    };

    use crate::hyperevm::utils::get_provider;

    use super::*;

    #[tokio::test]
    async fn test_hyperbeat_ultra_hype() {
        dotenv::dotenv().ok();

        let provider = get_provider();
        let erc4626 = ERC4626Vault::hyperbeat_ultra_hype().await.unwrap();
        let tx_hash = "0xa389856fe1139a04ef6fe8f8ab4c3b5044bded8e94a8c17cda08ec8bcf47e652";
        let tx_hash = TxHash::from_str(tx_hash).unwrap();

        let deposit_receipt = provider.get_transaction_receipt(tx_hash).await.unwrap().unwrap();

        let logs = deposit_receipt.logs();

        for log in logs {
            let event = erc4626.handle_log(&log).await.unwrap();
            println!("{:?}", event);
        }

        let tx_hash = "0x192e48e99e77cd4567b50841f7c84f6fb24bcff7abc606b88dc1e698d4522e44";
        let withdrawal_receipt =
            provider.get_transaction_receipt(tx_hash.parse().unwrap()).await.unwrap().unwrap();
        let logs = withdrawal_receipt.logs();

        for log in logs {
            let event = erc4626.handle_log(&log).await.unwrap();
            println!("{:?}", event);
        }

        let tx_hash = "0xd59a12d8239358e41fc23cc83419705521c230561459ad6573c28b92a550274b";
        let withdrawal_processed_receipt =
            provider.get_transaction_receipt(tx_hash.parse().unwrap()).await.unwrap().unwrap();
        println!("{:?}", withdrawal_processed_receipt.from);
        let logs = withdrawal_processed_receipt.logs();
        for log in logs {
            let event = erc4626.handle_log(&log).await.unwrap();
            println!("{:?}", event);
        }
    }

    #[test]
    fn test_serde() {
        let event = IERC4626::Deposit {
            sender: Address::from_str("0x96C6cBB6251Ee1c257b2162ca0f39AA5Fa44B1FB").unwrap(),
            owner: Address::from_str("0x96C6cBB6251Ee1c257b2162ca0f39AA5Fa44B1FB").unwrap(),
            assets: U256::from(100),
            shares: U256::from(100),
        };

        let json = serde_json::to_string(&event).unwrap();
        println!("{:#?}", json);
    }
}
