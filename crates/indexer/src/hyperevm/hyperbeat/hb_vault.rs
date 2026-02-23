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
    utils::{decimals_correction, get_provider, u256_decimal_string},
};

sol!(

    #[sol(rpc)]
    #[derive(Debug, Serialize, Deserialize)]
    interface IDataFeed {
        /**
         * @notice upgradeable pattern contract`s initializer
         * @param _ac MidasAccessControl contract address
         * @param _aggregator AggregatorV3Interface contract address
         * @param _healthyDiff max. staleness time for data feed answers
         * @param _minExpectedAnswer min.expected answer value from data feed
         * @param _maxExpectedAnswer max.expected answer value from data feed
         */
        function initialize(
            address _ac,
            address _aggregator,
            uint256 _healthyDiff,
            int256 _minExpectedAnswer,
            int256 _maxExpectedAnswer
        ) external;

        /**
         * @notice updates `aggregator` address
         * @param _aggregator new AggregatorV3Interface contract address
         */
        function changeAggregator(address _aggregator) external;

        /**
         * @notice fetches answer from aggregator
         * and converts it to the base18 precision
         * @return answer fetched aggregator answer
         */
        function getDataInBase18() external view returns (uint256 answer);

        /**
         * @dev describes a role, owner of which can manage this feed
         * @return role descriptor
         */
        function feedAdminRole() external view returns (bytes32);
    }

    #[sol(rpc)]
    #[derive(Debug, Serialize, Deserialize)]
    interface IDepositVault {
        struct TokenConfig {
            address dataFeed;
            uint256 fee;
            uint256 allowance;
            bool stable;
        }

        mapping(address => TokenConfig) public tokensConfig;

        IDataFeed public mTokenDataFeed;

        enum RequestStatus {
            Pending,
            Processed,
            Canceled
        }

        struct Request {
            address sender;
            address tokenIn;
            RequestStatus status;
            #[serde(with = "u256_decimal_string")]
            uint256 depositedUsdAmount;
            #[serde(with = "u256_decimal_string")]
            uint256 usdAmountWithoutFees;
            #[serde(with = "u256_decimal_string")]
            uint256 tokenOutRate;
        }

        mapping(uint256 => Request) public mintRequests;

        event DepositInstant(
            address indexed user,
            address indexed tokenIn,
            #[serde(with = "u256_decimal_string")]
            uint256 amountUsd,
            #[serde(with = "u256_decimal_string")]
            uint256 amountToken,
            #[serde(with = "u256_decimal_string")]
            uint256 fee,
            #[serde(with = "u256_decimal_string")]
            uint256 minted,
            bytes32 referrerId
        );

        event DepositRequest(
            #[serde(with = "u256_decimal_string")]
            uint256 indexed requestId,
            address indexed user,
            address indexed tokenIn,
            #[serde(with = "u256_decimal_string")]
            uint256 amountToken,
            #[serde(with = "u256_decimal_string")]
            uint256 amountUsd,
            #[serde(with = "u256_decimal_string")]
            uint256 fee,
            #[serde(with = "u256_decimal_string")]
            uint256 tokenOutRate,
            bytes32 referrerId
        );

        event ApproveRequest(
            #[serde(with = "u256_decimal_string")]
            uint256 indexed requestId,
            #[serde(with = "u256_decimal_string")]
            uint256 newOutRate
        );

        event SafeApproveRequest(
            #[serde(with = "u256_decimal_string")]
            uint256 indexed requestId,
            #[serde(with = "u256_decimal_string")]
            uint256 newOutRate
        );

        event RejectRequest(
            #[serde(with = "u256_decimal_string")]
            uint256 indexed requestId,
            address indexed user
        );
    }

    #[sol(rpc)]
    #[derive(Debug, Serialize, Deserialize)]
    interface IRedemptionVault {
        enum RequestStatus {
            Pending,
            Processed,
            Canceled
        }

        struct TokenConfig {
            address dataFeed;
            uint256 fee;
            uint256 allowance;
            bool stable;
        }

        mapping(address => TokenConfig) public tokensConfig;

        struct Request {
            address sender;
            address tokenOut;
            RequestStatus status;
            #[serde(with = "u256_decimal_string")]
            uint256 amountMToken;
            #[serde(with = "u256_decimal_string")]
            uint256 mTokenRate;
            #[serde(with = "u256_decimal_string")]
            uint256 tokenOutRate;
        }

        mapping(uint256 => Request) public redeemRequests;

        event RedeemInstant(
            address indexed user,
            address indexed tokenOut,
            #[serde(with = "u256_decimal_string")]
            uint256 amount,
            #[serde(with = "u256_decimal_string")]
            uint256 feeAmount,
            #[serde(with = "u256_decimal_string")]
            uint256 amountTokenOut
        );

        event RedeemRequest(
            #[serde(with = "u256_decimal_string")]
            uint256 indexed requestId,
            address indexed user,
            address indexed tokenOut,
            #[serde(with = "u256_decimal_string")]
            uint256 amountMTokenIn,
            #[serde(with = "u256_decimal_string")]
            uint256 feeAmount
        );

        event ApproveRequest(
            #[serde(with = "u256_decimal_string")]
            uint256 indexed requestId,
            #[serde(with = "u256_decimal_string")]
            uint256 newMTokenRate
        );

        event SafeApproveRequest(
            #[serde(with = "u256_decimal_string")]
            uint256 indexed requestId,
            #[serde(with = "u256_decimal_string")]
            uint256 newMTokenRate
        );

        event RejectRequest(
            #[serde(with = "u256_decimal_string")]
            uint256 indexed requestId,
            address indexed user
        );
    }
);

#[derive(Clone)]
pub struct HBVault {
    pub name: &'static str,
    pub deposit_vault: Address,
    pub redemption_vault: Address,
    pub share_token: Address,
    pub share_token_decimals: u8,
    pub share_token_symbol: String,
    pub stable_asset_token: Address,
    pub stable_asset_token_decimals: u8,
    pub stable_asset_token_symbol: String,
}

impl HBVault {
    pub fn new(
        name: &'static str,
        deposit_vault: Address,
        redemption_vault: Address,
        share_token: Address,
        share_token_decimals: u8,
        share_token_symbol: String,
        stable_asset_token: Address,
        stable_asset_token_decimals: u8,
        stable_asset_token_symbol: String,
    ) -> Self {
        Self {
            name,
            deposit_vault,
            redemption_vault,
            share_token,
            share_token_decimals,
            share_token_symbol,
            stable_asset_token,
            stable_asset_token_symbol,
            stable_asset_token_decimals,
        }
    }

    pub async fn hyperbeat_usdt() -> anyhow::Result<Self> {
        let share_token = Address::from_str("0x5e105266db42f78FA814322Bce7f388B4C2e61eb")?;
        let share_token_erc20 = IERC20::new(share_token, get_provider());
        let share_token_decimals = share_token_erc20.decimals().call().await?;
        let stable_asset_token = Address::from_str("0xB8CE59FC3717ada4C02eaDF9682A9e934F625ebb")?;
        let stable_asset_token_erc20 = IERC20::new(stable_asset_token, get_provider());
        let stable_asset_token_decimals = stable_asset_token_erc20.decimals().call().await?;
        let share_token_symbol = share_token_erc20.symbol().call().await?;
        let stable_asset_token_symbol = stable_asset_token_erc20.symbol().call().await?;
        Ok(Self {
            name: "Hyperbeat USDT",
            deposit_vault: Address::from_str("0xbE8A4f1a312b94A712F8E5367B02ae6E378E6F19").unwrap(),
            redemption_vault: Address::from_str("0xC898a5cbDb81F260bd5306D9F9B9A893D0FdF042")
                .unwrap(),
            share_token,
            share_token_decimals: share_token_decimals as u8,
            share_token_symbol,
            stable_asset_token,
            stable_asset_token_decimals: stable_asset_token_decimals as u8,
            stable_asset_token_symbol,
        })
    }

    pub async fn ventuals_vlp() -> anyhow::Result<Self> {
        let share_token = Address::from_str("0xD66d69c288d9a6FD735d7bE8b2e389970fC4fD42")?;
        let share_token_erc20 = IERC20::new(share_token, get_provider());
        let share_token_decimals = share_token_erc20.decimals().call().await?;
        let stable_asset_token = Address::from_str("0xB8CE59FC3717ada4C02eaDF9682A9e934F625ebb")?;
        let stable_asset_token_erc20 = IERC20::new(stable_asset_token, get_provider());
        let stable_asset_token_decimals = stable_asset_token_erc20.decimals().call().await?;
        let share_token_symbol = share_token_erc20.symbol().call().await?;
        let stable_asset_token_symbol = stable_asset_token_erc20.symbol().call().await?;
        Ok(Self {
            name: "Ventuals (HIP3) VLP Vault",
            deposit_vault: Address::from_str("0xc800f672EE8693BC0138E513038C84fe2D1B8a78").unwrap(),
            redemption_vault: Address::from_str("0x462B95575cb2D56de9d1aAaAAb452279B058Aa06")
                .unwrap(),
            share_token: Address::from_str("0xD66d69c288d9a6FD735d7bE8b2e389970fC4fD42").unwrap(),
            share_token_decimals: share_token_decimals as u8,
            share_token_symbol,
            stable_asset_token,
            stable_asset_token_decimals: stable_asset_token_decimals as u8,
            stable_asset_token_symbol,
        })
    }

    pub async fn dn_hype() -> anyhow::Result<Self> {
        let share_token = Address::from_str("0x949a7250Bb55Eb79BC6bCC97fCd1C473DB3e6F29")?;
        let share_token_erc20 = IERC20::new(share_token, get_provider());
        let share_token_decimals = share_token_erc20.decimals().call().await?;
        let stable_asset_token = Address::from_str("0xB8CE59FC3717ada4C02eaDF9682A9e934F625ebb")?;
        let stable_asset_token_erc20 = IERC20::new(stable_asset_token, get_provider());
        let stable_asset_token_decimals = stable_asset_token_erc20.decimals().call().await?;
        let share_token_symbol = share_token_erc20.symbol().call().await?;
        let stable_asset_token_symbol = stable_asset_token_erc20.symbol().call().await?;
        Ok(Self {
            name: "dnHYPE",
            deposit_vault: Address::from_str("0xa4a6b89354E278666fb908CcdB16276AE151ff00").unwrap(),
            redemption_vault: Address::from_str("0xBe61c1A27689c11b63378e84C9bB70A2cd616Fff")
                .unwrap(),
            share_token: Address::from_str("0x949a7250Bb55Eb79BC6bCC97fCd1C473DB3e6F29").unwrap(),
            share_token_decimals: share_token_decimals as u8,
            share_token_symbol,
            stable_asset_token,
            stable_asset_token_decimals: stable_asset_token_decimals as u8,
            stable_asset_token_symbol,
        })
    }

    pub async fn hyperbeat_usdc() -> anyhow::Result<Self> {
        let share_token = Address::from_str("0x057ced81348D57Aad579A672d521d7b4396E8a61")?;
        let share_token_erc20 = IERC20::new(share_token, get_provider());
        let share_token_decimals = share_token_erc20.decimals().call().await?;
        let stable_asset_token = Address::from_str("0xb88339CB7199b77E23DB6E890353E22632Ba630f")?;
        let stable_asset_token_erc20 = IERC20::new(stable_asset_token, get_provider());
        let stable_asset_token_decimals = stable_asset_token_erc20.decimals().call().await?;
        let share_token_symbol = share_token_erc20.symbol().call().await?;
        let stable_asset_token_symbol = stable_asset_token_erc20.symbol().call().await?;
        Ok(Self {
            name: "Hyperbeat USDC",
            deposit_vault: Address::from_str("0xd202CF41a607627cd1A31f650D13599b588eBd1c").unwrap(),
            redemption_vault: Address::from_str("0xBb820D0c85C0B5D1B0dC8C6D3541fbb1AB4C7a60")
                .unwrap(),
            share_token: Address::from_str("0x057ced81348D57Aad579A672d521d7b4396E8a61").unwrap(),
            share_token_decimals: share_token_decimals as u8,
            share_token_symbol,
            stable_asset_token,
            stable_asset_token_decimals: stable_asset_token_decimals as u8,
            stable_asset_token_symbol,
        })
    }

    pub async fn hyperbeat_lst_hype() -> anyhow::Result<Self> {
        let share_token = Address::from_str("0x81e064d0eB539de7c3170EDF38C1A42CBd752A76")?;
        let share_token_erc20 = IERC20::new(share_token, get_provider());
        let share_token_decimals = share_token_erc20.decimals().call().await?;

        let stable_asset_token = Address::from_str("0x5555555555555555555555555555555555555555")?;
        let stable_asset_token_erc20 = IERC20::new(stable_asset_token, get_provider());
        let stable_asset_token_decimals = stable_asset_token_erc20.decimals().call().await?;
        let share_token_symbol = share_token_erc20.symbol().call().await?;
        let stable_asset_token_symbol = stable_asset_token_erc20.symbol().call().await?;
        Ok(Self {
            name: "Hyperbeat lstHYPE",
            deposit_vault: Address::from_str("0x2b158D44eEbb03a025F75B79F1d8B3004Ac97737").unwrap(),
            redemption_vault: Address::from_str("0x1eff01e0784ae8d06a17AF29A2300D2A9cdA5440")
                .unwrap(),
            share_token: Address::from_str("0x81e064d0eB539de7c3170EDF38C1A42CBd752A76").unwrap(),
            share_token_decimals: share_token_decimals as u8,
            share_token_symbol,
            stable_asset_token,
            stable_asset_token_decimals: stable_asset_token_decimals as u8,
            stable_asset_token_symbol,
        })
    }

    pub async fn dn_pump() -> anyhow::Result<Self> {
        let share_token = Address::from_str("0x8858A307a85982c2B3CB2AcE1720237f2f09c39B")?;
        let share_token_erc20 = IERC20::new(share_token, get_provider());
        let share_token_decimals = share_token_erc20.decimals().call().await?;
        let stable_asset_token = Address::from_str("0xB8CE59FC3717ada4C02eaDF9682A9e934F625ebb")?;
        let stable_asset_token_erc20 = IERC20::new(stable_asset_token, get_provider());
        let stable_asset_token_decimals = stable_asset_token_erc20.decimals().call().await?;
        let share_token_symbol = share_token_erc20.symbol().call().await?;
        let stable_asset_token_symbol = stable_asset_token_erc20.symbol().call().await?;
        Ok(Self {
            name: "dnPUMP",
            deposit_vault: Address::from_str("0xaF8FfEDF0e57eE9f6518340b9eb913fFa7dBc66b").unwrap(),
            redemption_vault: Address::from_str("0x9c915C94066fF921264071aCB7D59DB6e0cBf0D7")
                .unwrap(),
            share_token: Address::from_str("0x8858A307a85982c2B3CB2AcE1720237f2f09c39B").unwrap(),
            share_token_decimals: share_token_decimals as u8,
            stable_asset_token,
            stable_asset_token_decimals: stable_asset_token_decimals as u8,
            stable_asset_token_symbol,
            share_token_symbol,
        })
    }

    pub async fn hyperbeat_xaut() -> anyhow::Result<Self> {
        let share_token = Address::from_str("0x6EB6724D8D3D4FF9E24d872E8c38403169dC05f8")?;
        let share_token_erc20 = IERC20::new(share_token, get_provider());
        let share_token_decimals = share_token_erc20.decimals().call().await?;
        let stable_asset_token = Address::from_str("0xf4D9235269a96aaDaFc9aDAe454a0618eBE37949")?;
        let stable_asset_token_erc20 = IERC20::new(stable_asset_token, get_provider());
        let stable_asset_token_decimals = stable_asset_token_erc20.decimals().call().await?;
        let share_token_symbol = share_token_erc20.symbol().call().await?;
        let stable_asset_token_symbol = stable_asset_token_erc20.symbol().call().await?;
        Ok(Self {
            name: "Hyperbeat XAUt",
            deposit_vault: Address::from_str("0x48fb106Ef0c0C1a19EdDC9C5d27A945E66DA1C4E").unwrap(),
            redemption_vault: Address::from_str("0xD26bB9B45140D17eF14FbD4fCa8Cf0d610ac50E7")
                .unwrap(),
            share_token: Address::from_str("0x6EB6724D8D3D4FF9E24d872E8c38403169dC05f8").unwrap(),
            share_token_decimals: share_token_decimals as u8,
            stable_asset_token,
            stable_asset_token_decimals: stable_asset_token_decimals as u8,
            stable_asset_token_symbol,
            share_token_symbol,
        })
    }

    pub async fn liquid_hype() -> anyhow::Result<Self> {
        let share_token = Address::from_str("0x441794D6a8F9A3739F5D4E98a728937b33489D29")?;
        let share_token_erc20 = IERC20::new(share_token, get_provider());
        let share_token_decimals = share_token_erc20.decimals().call().await?;

        let stable_asset_token = Address::from_str("0x5555555555555555555555555555555555555555")?;
        let stable_asset_token_erc20 = IERC20::new(stable_asset_token, get_provider());
        let stable_asset_token_decimals = stable_asset_token_erc20.decimals().call().await?;
        let share_token_symbol = share_token_erc20.symbol().call().await?;
        let stable_asset_token_symbol = stable_asset_token_erc20.symbol().call().await?;
        Ok(Self {
            name: "liquidHYPE",
            deposit_vault: Address::from_str("0xF538675D292d8b372712f44eaf306Cc66cF6d8DC").unwrap(),
            redemption_vault: Address::from_str("0x558806a80b42cAB4ED75c74bfB178EDc9087AA32")
                .unwrap(),
            share_token: Address::from_str("0x441794D6a8F9A3739F5D4E98a728937b33489D29").unwrap(),
            share_token_decimals: share_token_decimals as u8,
            stable_asset_token,
            stable_asset_token_decimals: stable_asset_token_decimals as u8,
            stable_asset_token_symbol,
            share_token_symbol,
        })
    }
}

impl HBVault {
    async fn convert_usd_token(&self, amount_in_usd: U256) -> anyhow::Result<(U256, U256)> {
        let rate = U256::from(10).pow(U256::from(18));
        let amount_in_token = (amount_in_usd * U256::from(10).pow(U256::from(18))) / rate;

        Ok((amount_in_token, rate))
    }

    async fn convert_share_to_usd(&self, shares: U256) -> anyhow::Result<(U256, U256)> {
        let provider = get_provider();
        let i = IDepositVault::new(self.deposit_vault, provider);
        let share_token_data_feed = i.mTokenDataFeed().call().await?;
        let data_feed = IDataFeed::new(share_token_data_feed, provider);

        let rate = data_feed.getDataInBase18().call().await?;

        let amount_in_usd = (shares * rate) / U256::from(10).pow(U256::from(18));

        Ok((amount_in_usd, rate))
    }

    fn truncate(&self, value: U256, decimals: u8) -> U256 {
        let value = decimals_correction::convert_from_base18(value, decimals);
        let value = decimals_correction::convert_to_base18(value, decimals);
        value
    }

    const fn transfromed_asset_decimals(&self) -> u8 {
        18
    }
}

#[async_trait]
impl HyperBeatVault for HBVault {
    fn name(&self) -> &'static str {
        self.name
    }

    fn share_token(&self) -> Address {
        self.share_token
    }

    fn share_decimals(&self) -> u8 {
        self.share_token_decimals
    }

    fn asset_token(&self) -> Address {
        self.stable_asset_token
    }

    fn asset_decimals(&self) -> u8 {
        self.stable_asset_token_decimals
    }

    async fn convert_to_asset(&self, shares: U256, _token_out: Address) -> anyhow::Result<U256> {
        let (amount_in_usd, m_token_rate) = self.convert_share_to_usd(shares).await?;
        let (_, token_out_rate) = self.convert_usd_token(amount_in_usd).await?;

        let amount_token_out = (shares * m_token_rate) / token_out_rate;
        let final_amount_in_dec18 = self.truncate(amount_token_out, self.asset_decimals());
        let final_amount =
            final_amount_in_dec18 / U256::from(10).pow(U256::from(18 - self.asset_decimals()));

        Ok(final_amount)
    }

    async fn handle_log(&self, log: &Log) -> anyhow::Result<Option<HBEvent>> {
        let topic0 = log.topic0().ok_or(anyhow::anyhow!("topic0 not found"))?;

        let (owner, inner, vault_metadata) = match (*topic0, log.address() == self.deposit_vault) {
            (IDepositVault::DepositInstant::SIGNATURE_HASH, true) => {
                let event = log.log_decode::<IDepositVault::DepositInstant>()?;
                let owner = event.inner.data.user;
                let asset = event.inner.data.tokenIn;
                let inner = HBEventInner::HBDepositVault(
                    IDepositVault::IDepositVaultEvents::DepositInstant(event.inner.data),
                );
                let vault_metadata = VaultMetadata {
                    vault_type: VaultType::Hyperbeat,
                    vault_name: self.name().to_string(),
                    vault: self.deposit_vault,
                    share_token: self.share_token,
                    share_token_decimals: self.share_token_decimals,
                    asset_token: asset,
                    share_token_symbol: self.share_token_symbol.clone(),
                    asset_token_symbol: self.stable_asset_token_symbol.clone(),
                    asset_token_decimals: self.transfromed_asset_decimals(),
                };
                (owner, inner, vault_metadata)
            }
            (IDepositVault::DepositRequest::SIGNATURE_HASH, true) => {
                let event = log.log_decode::<IDepositVault::DepositRequest>()?;
                let owner = event.inner.data.user;
                let asset = event.inner.data.tokenIn;
                let inner = HBEventInner::HBDepositVault(
                    IDepositVault::IDepositVaultEvents::DepositRequest(event.inner.data),
                );

                let vault_metadata = VaultMetadata {
                    vault_type: VaultType::Hyperbeat,
                    vault_name: self.name().to_string(),
                    vault: self.deposit_vault,
                    share_token: self.share_token,
                    share_token_decimals: self.share_token_decimals,
                    asset_token: asset,
                    share_token_symbol: self.share_token_symbol.clone(),
                    asset_token_symbol: self.stable_asset_token_symbol.clone(),
                    asset_token_decimals: self.transfromed_asset_decimals(),
                };
                (owner, inner, vault_metadata)
            }
            (IDepositVault::ApproveRequest::SIGNATURE_HASH, true) => {
                let event = log.log_decode::<IDepositVault::ApproveRequest>()?;
                let request_id = event.inner.data.requestId;
                let inner = HBEventInner::HBDepositVault(
                    IDepositVault::IDepositVaultEvents::ApproveRequest(event.inner.data),
                );

                let provider = get_provider();
                let i = IDepositVault::new(self.deposit_vault, provider);
                let request = i.mintRequests(request_id).call().await?;

                let vault_metadata = VaultMetadata {
                    vault_type: VaultType::Hyperbeat,
                    vault_name: self.name().to_string(),
                    vault: self.deposit_vault,
                    share_token: self.share_token,
                    share_token_decimals: self.share_token_decimals,
                    asset_token: request._1,
                    share_token_symbol: self.share_token_symbol.clone(),
                    asset_token_symbol: self.stable_asset_token_symbol.clone(),
                    asset_token_decimals: self.transfromed_asset_decimals(),
                };
                (request._0, inner, vault_metadata)
            }
            (IDepositVault::SafeApproveRequest::SIGNATURE_HASH, true) => {
                let event = log.log_decode::<IDepositVault::SafeApproveRequest>()?;
                let request_id = event.inner.data.requestId;
                let provider = get_provider();
                let i = IDepositVault::new(self.deposit_vault, provider);
                let request = i.mintRequests(request_id).call().await?;
                let inner = HBEventInner::HBDepositVault(
                    IDepositVault::IDepositVaultEvents::SafeApproveRequest(event.inner.data),
                );
                let vault_metadata = VaultMetadata {
                    vault_type: VaultType::Hyperbeat,
                    vault_name: self.name().to_string(),
                    vault: self.deposit_vault,
                    share_token: self.share_token,
                    share_token_decimals: self.share_token_decimals,
                    asset_token: request._1,
                    share_token_symbol: self.share_token_symbol.clone(),
                    asset_token_symbol: self.stable_asset_token_symbol.clone(),
                    asset_token_decimals: self.transfromed_asset_decimals(),
                };
                (request._0, inner, vault_metadata)
            }
            (IDepositVault::RejectRequest::SIGNATURE_HASH, true) => {
                let event = log.log_decode::<IDepositVault::RejectRequest>()?;
                let request_id = event.inner.data.requestId;
                let provider = get_provider();
                let i = IDepositVault::new(self.deposit_vault, provider);
                let request = i.mintRequests(request_id).call().await?;
                let inner = HBEventInner::HBDepositVault(
                    IDepositVault::IDepositVaultEvents::RejectRequest(event.inner.data),
                );
                let vault_metadata = VaultMetadata {
                    vault_type: VaultType::Hyperbeat,
                    vault_name: self.name().to_string(),
                    vault: self.deposit_vault,
                    share_token: self.share_token,
                    share_token_decimals: self.share_token_decimals,
                    asset_token: request._1,
                    share_token_symbol: self.share_token_symbol.clone(),
                    asset_token_symbol: self.stable_asset_token_symbol.clone(),
                    asset_token_decimals: self.transfromed_asset_decimals(),
                };
                (request._0, inner, vault_metadata)
            }
            (IRedemptionVault::RedeemInstant::SIGNATURE_HASH, false) => {
                let event = log.log_decode::<IRedemptionVault::RedeemInstant>()?;
                let owner = event.inner.data.user;
                let asset = event.inner.data.tokenOut;
                let inner = HBEventInner::HBRedemptionVault(
                    IRedemptionVault::IRedemptionVaultEvents::RedeemInstant(event.inner.data),
                );
                let vault_metadata = VaultMetadata {
                    vault_type: VaultType::Hyperbeat,
                    vault_name: self.name().to_string(),
                    vault: self.redemption_vault,
                    share_token: self.share_token,
                    share_token_decimals: self.share_token_decimals,
                    asset_token: asset,
                    share_token_symbol: self.share_token_symbol.clone(),
                    asset_token_symbol: self.stable_asset_token_symbol.clone(),
                    asset_token_decimals: self.transfromed_asset_decimals(),
                };
                (owner, inner, vault_metadata)
            }
            (IRedemptionVault::RedeemRequest::SIGNATURE_HASH, false) => {
                let event = log.log_decode::<IRedemptionVault::RedeemRequest>()?;
                let request_id = event.inner.data.requestId;
                let provider = get_provider();
                let i = IRedemptionVault::new(self.redemption_vault, provider);
                let request = i.redeemRequests(request_id).call().await?;
                let inner = HBEventInner::HBRedemptionVault(
                    IRedemptionVault::IRedemptionVaultEvents::RedeemRequest(event.inner.data),
                );
                let vault_metadata = VaultMetadata {
                    vault_type: VaultType::Hyperbeat,
                    vault_name: self.name().to_string(),
                    vault: self.redemption_vault,
                    share_token: self.share_token,
                    share_token_decimals: self.share_token_decimals,
                    asset_token: request._1,
                    share_token_symbol: self.share_token_symbol.clone(),
                    asset_token_symbol: self.stable_asset_token_symbol.clone(),
                    asset_token_decimals: self.transfromed_asset_decimals(),
                };
                (request._0, inner, vault_metadata)
            }
            (IRedemptionVault::ApproveRequest::SIGNATURE_HASH, false) => {
                let event = log.log_decode::<IRedemptionVault::ApproveRequest>()?;
                let request_id = event.inner.data.requestId;
                let inner = HBEventInner::HBRedemptionVault(
                    IRedemptionVault::IRedemptionVaultEvents::ApproveRequest(event.inner.data),
                );
                let provider = get_provider();
                let i = IRedemptionVault::new(self.redemption_vault, provider);
                let request = i.redeemRequests(request_id).call().await?;
                let vault_metadata = VaultMetadata {
                    vault_type: VaultType::Hyperbeat,
                    vault_name: self.name().to_string(),
                    vault: self.redemption_vault,
                    share_token: self.share_token,
                    share_token_decimals: self.share_token_decimals,
                    asset_token: request._1,
                    share_token_symbol: self.share_token_symbol.clone(),
                    asset_token_symbol: self.stable_asset_token_symbol.clone(),
                    asset_token_decimals: self.transfromed_asset_decimals(),
                };
                (request._0, inner, vault_metadata)
            }
            (IRedemptionVault::SafeApproveRequest::SIGNATURE_HASH, false) => {
                let event = log.log_decode::<IRedemptionVault::SafeApproveRequest>()?;
                let request_id = event.inner.data.requestId;
                let inner = HBEventInner::HBRedemptionVault(
                    IRedemptionVault::IRedemptionVaultEvents::SafeApproveRequest(event.inner.data),
                );
                let provider = get_provider();
                let i = IRedemptionVault::new(self.redemption_vault, provider);
                let request = i.redeemRequests(request_id).call().await?;
                let vault_metadata = VaultMetadata {
                    vault_type: VaultType::Hyperbeat,
                    vault_name: self.name().to_string(),
                    vault: self.redemption_vault,
                    share_token: self.share_token,
                    share_token_decimals: self.share_token_decimals,
                    asset_token: request._1,
                    share_token_symbol: self.share_token_symbol.clone(),
                    asset_token_symbol: self.stable_asset_token_symbol.clone(),
                    asset_token_decimals: self.transfromed_asset_decimals(),
                };
                (request._0, inner, vault_metadata)
            }
            (IRedemptionVault::RejectRequest::SIGNATURE_HASH, false) => {
                let event = log.log_decode::<IRedemptionVault::RejectRequest>()?;
                let request_id = event.inner.data.requestId;
                let provider = get_provider();
                let i = IRedemptionVault::new(self.redemption_vault, provider);
                let request = i.redeemRequests(request_id).call().await?;
                let inner = HBEventInner::HBRedemptionVault(
                    IRedemptionVault::IRedemptionVaultEvents::RejectRequest(event.inner.data),
                );
                let vault_metadata = VaultMetadata {
                    vault_type: VaultType::Hyperbeat,
                    vault_name: self.name().to_string(),
                    vault: self.redemption_vault,
                    share_token: self.share_token,
                    share_token_decimals: self.share_token_decimals,
                    asset_token: request._1,
                    share_token_symbol: self.share_token_symbol.clone(),
                    asset_token_symbol: self.stable_asset_token_symbol.clone(),
                    asset_token_decimals: self.transfromed_asset_decimals(),
                };
                (request._0, inner, vault_metadata)
            }
            _ => return Ok(None),
        };

        Ok(Some(HBEvent { user: owner, event: inner, vault_metadata }))
    }

    fn belongs_to(&self, address: &Address) -> bool {
        address == &self.deposit_vault || address == &self.redemption_vault
    }
}

#[cfg(test)]
mod tests {
    use alloy::{primitives::U256, providers::Provider};

    use crate::hyperevm::{
        hyperbeat::{HyperBeatVault, hb_vault::HBVault},
        utils::{get_provider, hype_token},
    };

    #[tokio::test]
    async fn test_hyperbeat_usdt() {
        dotenv::dotenv().ok();
        tracing_subscriber::fmt::init();

        let provider = get_provider();
        let hb_vault = HBVault::hyperbeat_usdt().await.unwrap();
        let tx_hash = "0x8a4094a3b15171a7f58166135f02de027f788ab6da56099f6928c8e9e7819e13";
        let deposit_receipt =
            provider.get_transaction_receipt(tx_hash.parse().unwrap()).await.unwrap().unwrap();
        let logs = deposit_receipt.logs();
        for log in logs {
            let event = hb_vault.handle_log(&log).await.unwrap();
            println!("{:?}", event);
        }

        let tx_hash = "0xb96e2b0fe9135a09af653a7a32781cac6bae9df53855ee3f564f49202b086af4";
        let redeem_request_receipt =
            provider.get_transaction_receipt(tx_hash.parse().unwrap()).await.unwrap().unwrap();
        let logs = redeem_request_receipt.logs();
        for log in logs {
            let event = hb_vault.handle_log(&log).await.unwrap();
            if let Some(event) = event {
                let activity_event = event.clone().into_activity_event(1 as i64).unwrap();
                println!("{:#?}", serde_json::to_string(&activity_event).unwrap());
            }
        }

        let tx_hash = "0x0a8dc30826eb6853c717f298a6d3db208c997e9654568681800457fa6f485e20";
        let approve_request_receipt =
            provider.get_transaction_receipt(tx_hash.parse().unwrap()).await.unwrap().unwrap();
        let logs = approve_request_receipt.logs();
        for log in logs {
            let event = hb_vault.handle_log(&log).await.unwrap();
            println!("{:?}", event);
        }
    }

    #[tokio::test]
    async fn test_convert_to_asset() {
        dotenv::dotenv().ok();

        let hb_vault = HBVault::hyperbeat_lst_hype().await.unwrap();
        let token_out = hype_token::address();
        let assets =
            hb_vault.convert_to_asset(U256::from(10).pow(U256::from(18)), token_out).await.unwrap();
        println!("{:?}", assets);
    }

    #[tokio::test]
    async fn test_handle_log() {
        dotenv::dotenv().ok();

        let tx_hash = "0x72d987dccd5516ec55bebe5c66109acad20b4b71eb9abab01c9cf5fff97ba078";

        let hb_vault = HBVault::hyperbeat_lst_hype().await.unwrap();

        let provider = get_provider();
        let receipt =
            provider.get_transaction_receipt(tx_hash.parse().unwrap()).await.unwrap().unwrap();
        let logs = receipt.logs();
        for log in logs {
            let event = hb_vault.handle_log(&log).await.unwrap();
            println!("{:?}", event);
        }
    }
}
