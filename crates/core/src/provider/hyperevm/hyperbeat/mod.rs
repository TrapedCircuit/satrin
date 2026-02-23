use alloy::{primitives::Address, providers::DynProvider};

mod erc4626;
mod hb_vault;

pub use erc4626::{Erc4626Ops, IERC4626};
pub use hb_vault::{
    DataFeedOps, DepositVaultOps, IDataFeed, IDepositVault, IRedemptionVault, RedemptionVaultOps,
};

/// HyperBeat operations - provides access to all HyperBeat vault operations
pub struct HyperbeatOps<'a> {
    provider: &'a DynProvider,
}

impl<'a> HyperbeatOps<'a> {
    pub fn new(provider: &'a DynProvider) -> Self {
        Self { provider }
    }

    /// Get ERC4626 vault operations for an address
    pub fn erc4626(&self, address: Address) -> Erc4626Ops<'a> {
        Erc4626Ops::new(self.provider, address)
    }

    /// Get deposit vault operations for an address
    pub fn deposit_vault(&self, address: Address) -> DepositVaultOps<'a> {
        DepositVaultOps::new(self.provider, address)
    }

    /// Get redemption vault operations for an address
    pub fn redemption_vault(&self, address: Address) -> RedemptionVaultOps<'a> {
        RedemptionVaultOps::new(self.provider, address)
    }

    /// Get data feed operations for an address
    pub fn data_feed(&self, address: Address) -> DataFeedOps<'a> {
        DataFeedOps::new(self.provider, address)
    }
}
