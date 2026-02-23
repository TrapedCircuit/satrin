use alloy::{
    primitives::{Address, U256},
    providers::DynProvider,
    sol,
};
use backon::{ExponentialBuilder, Retryable};

sol! {
    #[sol(rpc)]
    interface IERC4626 {
        // Events
        event Deposit(address indexed sender, address indexed owner, uint256 assets, uint256 shares);
        event Withdraw(address indexed sender, address indexed receiver, address indexed owner, uint256 assets, uint256 shares);
        event WithdrawalRequested(address ownerAddr, address receiverAddr, uint256 shares, uint256 assets, uint256 fee, uint256 year, uint256 month, uint256 day);
        event WithdrawalProcessed(uint256 assetsAmount, uint256 processedOn, address receiverAddr, uint256 requestedOn, bool wasBlacklisted);

        // View functions
        function asset() external view returns (address assetTokenAddress);
        function totalAssets() external view returns (uint256 totalManagedAssets);
        function convertToShares(uint256 assets) external view returns (uint256 shares);
        function convertToAssets(uint256 shares) external view returns (uint256 assets);
        function maxDeposit(address receiver) external view returns (uint256 maxAssets);
        function previewDeposit(uint256 assets) external view returns (uint256 shares);
        function maxMint(address receiver) external view returns (uint256 maxShares);
        function previewMint(uint256 shares) external view returns (uint256 assets);
        function maxWithdraw(address owner) external view returns (uint256 maxAssets);
        function previewWithdraw(uint256 assets) external view returns (uint256 shares);
        function maxRedeem(address owner) external view returns (uint256 maxShares);
        function previewRedeem(uint256 shares) external view returns (uint256 assets);

        // Mutative functions
        function deposit(uint256 assets, address receiver) external returns (uint256 shares);
        function mint(uint256 shares, address receiver) external returns (uint256 assets);
        function withdraw(uint256 assets, address receiver, address owner) external returns (uint256 shares);
        function redeem(uint256 shares, address receiver, address owner) external returns (uint256 assets);
    }
}

pub struct Erc4626Ops<'a> {
    contract: IERC4626::IERC4626Instance<&'a DynProvider>,
}

impl<'a> Erc4626Ops<'a> {
    pub fn new(provider: &'a DynProvider, address: Address) -> Self {
        Self { contract: IERC4626::new(address, provider) }
    }

    /// Get the contract address
    pub fn address(&self) -> Address {
        *self.contract.address()
    }

    /// Get the underlying asset address
    pub async fn asset(&self) -> anyhow::Result<Address> {
        (|| async { Ok(self.contract.asset().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get total assets managed by the vault
    pub async fn total_assets(&self) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.totalAssets().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Convert assets to shares
    pub async fn convert_to_shares(&self, assets: U256) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.convertToShares(assets).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Convert shares to assets
    pub async fn convert_to_assets(&self, shares: U256) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.convertToAssets(shares).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get max deposit for a receiver
    pub async fn max_deposit(&self, receiver: Address) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.maxDeposit(receiver).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Preview deposit (how many shares for given assets)
    pub async fn preview_deposit(&self, assets: U256) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.previewDeposit(assets).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get max mint for a receiver
    pub async fn max_mint(&self, receiver: Address) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.maxMint(receiver).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Preview mint (how many assets for given shares)
    pub async fn preview_mint(&self, shares: U256) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.previewMint(shares).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get max withdraw for an owner
    pub async fn max_withdraw(&self, owner: Address) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.maxWithdraw(owner).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Preview withdraw (how many shares for given assets)
    pub async fn preview_withdraw(&self, assets: U256) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.previewWithdraw(assets).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get max redeem for an owner
    pub async fn max_redeem(&self, owner: Address) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.maxRedeem(owner).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Preview redeem (how many assets for given shares)
    pub async fn preview_redeem(&self, shares: U256) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.previewRedeem(shares).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }
}
