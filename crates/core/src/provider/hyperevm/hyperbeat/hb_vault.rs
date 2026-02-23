use alloy::{
    primitives::{Address, U256},
    providers::DynProvider,
    sol,
};
use backon::{ExponentialBuilder, Retryable};

sol! {
    #[sol(rpc)]
    interface IDataFeed {
        function initialize(address _ac, address _aggregator, uint256 _healthyDiff, int256 _minExpectedAnswer, int256 _maxExpectedAnswer) external;
        function changeAggregator(address _aggregator) external;
        function getDataInBase18() external view returns (uint256 answer);
        function feedAdminRole() external view returns (bytes32);
    }

    #[sol(rpc)]
    interface IDepositVault {
        // State
        IDataFeed public mTokenDataFeed;

        // Events
        event DepositInstant(address indexed user, address indexed tokenIn, uint256 amountUsd, uint256 amountToken, uint256 fee, uint256 minted, bytes32 referrerId);
        event DepositRequest(uint256 indexed requestId, address indexed user, address indexed tokenIn, uint256 amountToken, uint256 amountUsd, uint256 fee, uint256 tokenOutRate, bytes32 referrerId);
        event ApproveRequest(uint256 indexed requestId, uint256 newOutRate);
        event SafeApproveRequest(uint256 indexed requestId, uint256 newOutRate);
        event RejectRequest(uint256 indexed requestId, address indexed user);
    }

    #[sol(rpc)]
    interface IRedemptionVault {
        // Events
        event RedeemInstant(address indexed user, address indexed tokenOut, uint256 amount, uint256 feeAmount, uint256 amountTokenOut);
        event RedeemRequest(uint256 indexed requestId, address indexed user, address indexed tokenOut, uint256 amountMTokenIn, uint256 feeAmount);
        event ApproveRequest(uint256 indexed requestId, uint256 newMTokenRate);
        event SafeApproveRequest(uint256 indexed requestId, uint256 newMTokenRate);
        event RejectRequest(uint256 indexed requestId, address indexed user);
    }
}

pub struct DepositVaultOps<'a> {
    contract: IDepositVault::IDepositVaultInstance<&'a DynProvider>,
}

impl<'a> DepositVaultOps<'a> {
    pub fn new(provider: &'a DynProvider, address: Address) -> Self {
        Self { contract: IDepositVault::new(address, provider) }
    }

    /// Get the contract address
    pub fn address(&self) -> Address {
        *self.contract.address()
    }

    /// Get the mToken data feed address
    pub async fn m_token_data_feed(&self) -> anyhow::Result<Address> {
        (|| async { Ok(self.contract.mTokenDataFeed().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }
}

pub struct RedemptionVaultOps<'a> {
    contract: IRedemptionVault::IRedemptionVaultInstance<&'a DynProvider>,
}

impl<'a> RedemptionVaultOps<'a> {
    pub fn new(provider: &'a DynProvider, address: Address) -> Self {
        Self { contract: IRedemptionVault::new(address, provider) }
    }

    /// Get the contract address
    pub fn address(&self) -> Address {
        *self.contract.address()
    }
}

pub struct DataFeedOps<'a> {
    contract: IDataFeed::IDataFeedInstance<&'a DynProvider>,
}

impl<'a> DataFeedOps<'a> {
    pub fn new(provider: &'a DynProvider, address: Address) -> Self {
        Self { contract: IDataFeed::new(address, provider) }
    }

    /// Get the contract address
    pub fn address(&self) -> Address {
        *self.contract.address()
    }

    /// Get data in base18 precision
    pub async fn get_data_in_base18(&self) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.getDataInBase18().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }
}
