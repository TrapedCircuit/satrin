use alloy::{
    primitives::{Address, U256},
    providers::DynProvider,
    sol,
};
use backon::{ExponentialBuilder, Retryable};

sol! {
    #[sol(rpc)]
    interface IERC20 {
        function name() external view returns (string memory);
        function symbol() external view returns (string memory);
        function decimals() external view returns (uint8);
        function totalSupply() external view returns (uint256);
        function balanceOf(address account) external view returns (uint256);
        function transfer(address to, uint256 amount) external returns (bool);
        function allowance(address owner, address spender) external view returns (uint256);
        function approve(address spender, uint256 amount) external returns (bool);
        function transferFrom(address from, address to, uint256 amount) external returns (bool);

        event Transfer(address indexed from, address indexed to, uint256 value);
        event Approval(address indexed owner, address indexed spender, uint256 value);
    }
}

pub struct Erc20Ops<'a> {
    contract: IERC20::IERC20Instance<&'a DynProvider>,
}

impl<'a> Erc20Ops<'a> {
    pub fn new(provider: &'a DynProvider, address: Address) -> Self {
        Self { contract: IERC20::new(address, provider) }
    }

    /// Get the contract address
    pub fn address(&self) -> Address {
        *self.contract.address()
    }

    /// Get token name
    pub async fn name(&self) -> anyhow::Result<String> {
        (|| async { Ok(self.contract.name().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get token symbol
    pub async fn symbol(&self) -> anyhow::Result<String> {
        (|| async { Ok(self.contract.symbol().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get token decimals
    pub async fn decimals(&self) -> anyhow::Result<u8> {
        (|| async { Ok(self.contract.decimals().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get total supply
    pub async fn total_supply(&self) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.totalSupply().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get balance of an address
    pub async fn balance_of(&self, account: Address) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.balanceOf(account).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get allowance
    pub async fn allowance(&self, owner: Address, spender: Address) -> anyhow::Result<U256> {
        (|| async { Ok(self.contract.allowance(owner, spender).call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }
}
