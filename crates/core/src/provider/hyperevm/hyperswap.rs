use alloy::{
    primitives::{Address, Signed, Uint},
    providers::DynProvider,
    sol,
};
use backon::{ExponentialBuilder, Retryable};

/// 24-bit unsigned integer (for fee)
pub type U24 = Uint<24, 1>;
/// 24-bit signed integer (for tick)
pub type I24 = Signed<24, 1>;
/// 160-bit unsigned integer (for sqrt price)
pub type U160 = Uint<160, 3>;

sol! {
    #[sol(rpc)]
    interface HyperswapV3 {
        // View functions
        function liquidity() external view returns (uint128);
        function factory() external view returns (address);
        function token0() external view returns (address);
        function token1() external view returns (address);
        function fee() external view returns (uint24);
        function tickSpacing() external view returns (int24);
        function slot0() external view returns (
            uint160 sqrtPriceX96,
            int24 tick,
            uint16 observationIndex,
            uint16 observationCardinality,
            uint16 observationCardinalityNext,
            uint8 feeProtocol,
            bool unlocked
        );

        // Events
        event PoolCreated(address indexed token0, address indexed token1, uint24 indexed fee, int24 tickSpacing, address pool);
        event Initialize(uint160 sqrtPriceX96, int24 tick);
        event Mint(address sender, address indexed owner, int24 indexed tickLower, int24 indexed tickUpper, uint128 amount, uint256 amount0, uint256 amount1);
        event Collect(address sender, address indexed owner, int24 indexed tickLower, int24 indexed tickUpper, uint128 amount, uint256 amount0, uint256 amount1);
        event Burn(address indexed owner, int24 indexed tickLower, int24 indexed tickUpper, uint128 amount, uint256 amount0, uint256 amount1);
        event Swap(address indexed sender, address indexed recipient, int256 amount0, int256 amount1, uint160 sqrtPriceX96, uint128 liquidity, int24 tick);
    }
}

/// HyperSwap V3 pool slot0 data
#[derive(Debug, Clone, Copy)]
pub struct Slot0 {
    pub sqrt_price_x96: U160,
    pub tick: I24,
    pub observation_index: u16,
    pub observation_cardinality: u16,
    pub observation_cardinality_next: u16,
    pub fee_protocol: u8,
    pub unlocked: bool,
}

/// HyperSwap V3 pool operations
pub struct HyperswapOps<'a> {
    contract: HyperswapV3::HyperswapV3Instance<&'a DynProvider>,
}

impl<'a> HyperswapOps<'a> {
    pub fn new(provider: &'a DynProvider, address: Address) -> Self {
        Self { contract: HyperswapV3::new(address, provider) }
    }

    /// Get the contract address
    pub fn address(&self) -> Address {
        *self.contract.address()
    }

    /// Get current liquidity
    pub async fn liquidity(&self) -> anyhow::Result<u128> {
        (|| async { Ok(self.contract.liquidity().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get factory address
    pub async fn factory(&self) -> anyhow::Result<Address> {
        (|| async { Ok(self.contract.factory().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get token0 address
    pub async fn token0(&self) -> anyhow::Result<Address> {
        (|| async { Ok(self.contract.token0().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get token1 address
    pub async fn token1(&self) -> anyhow::Result<Address> {
        (|| async { Ok(self.contract.token1().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get pool fee (in hundredths of a bip, i.e. 1e-6)
    pub async fn fee(&self) -> anyhow::Result<U24> {
        (|| async { Ok(self.contract.fee().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get tick spacing
    pub async fn tick_spacing(&self) -> anyhow::Result<I24> {
        (|| async { Ok(self.contract.tickSpacing().call().await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get slot0 data (price, tick, etc.)
    pub async fn slot0(&self) -> anyhow::Result<Slot0> {
        (|| async {
            let result = self.contract.slot0().call().await?;
            Ok(Slot0 {
                sqrt_price_x96: result.sqrtPriceX96,
                tick: result.tick,
                observation_index: result.observationIndex,
                observation_cardinality: result.observationCardinality,
                observation_cardinality_next: result.observationCardinalityNext,
                fee_protocol: result.feeProtocol,
                unlocked: result.unlocked,
            })
        })
        .retry(ExponentialBuilder::default())
        .await
    }

    /// Get current sqrt price X96
    pub async fn sqrt_price_x96(&self) -> anyhow::Result<U160> {
        Ok(self.slot0().await?.sqrt_price_x96)
    }

    /// Get current tick
    pub async fn current_tick(&self) -> anyhow::Result<I24> {
        Ok(self.slot0().await?.tick)
    }
}
