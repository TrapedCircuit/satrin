use alloy::{
    primitives::Address,
    providers::{DynProvider, Provider, ProviderBuilder},
    rpc::types::{Block, Filter, Log, TransactionReceipt},
};
use backon::{ExponentialBuilder, Retryable};

pub mod erc20;
pub mod hyperbeat;
pub mod hyperswap;
pub mod utils;

pub use utils::*;

#[derive(Clone)]
pub struct HyperEvmProvider {
    provider: DynProvider,
}

impl HyperEvmProvider {
    /// Create a new provider from RPC URL
    pub fn new(rpc_url: &str) -> Self {
        let provider = ProviderBuilder::new().connect_http(rpc_url.parse().unwrap()).erased();
        Self { provider }
    }

    /// Get the inner alloy provider
    pub fn inner(&self) -> &DynProvider {
        &self.provider
    }

    /// Get the latest block number
    pub async fn get_block_number(&self) -> anyhow::Result<u64> {
        Ok(self.provider.get_block_number().await?)
    }

    /// Get logs matching the filter
    pub async fn get_logs(&self, filter: &Filter) -> anyhow::Result<Vec<Log>> {
        (|| async {
            self.provider
                .get_logs(filter)
                .await
                .map_err(|e| anyhow::anyhow!("get_logs error: {e:?}"))
        })
        .retry(ExponentialBuilder::default())
        .await
    }

    /// Get block by number
    pub async fn get_block(&self, block_number: u64) -> anyhow::Result<Block> {
        (|| async {
            self.provider
                .get_block(block_number.into())
                .await?
                .ok_or_else(|| anyhow::anyhow!("Block {block_number} not found"))
        })
        .retry(ExponentialBuilder::default())
        .await
    }

    /// Get block timestamp
    pub async fn get_block_timestamp(&self, block_number: u64) -> anyhow::Result<u64> {
        let block = self.get_block(block_number).await?;
        Ok(block.header.timestamp)
    }

    /// Get transaction receipt
    pub async fn get_transaction_receipt(
        &self,
        tx_hash: alloy::primitives::TxHash,
    ) -> anyhow::Result<Option<TransactionReceipt>> {
        (|| async { Ok(self.provider.get_transaction_receipt(tx_hash).await?) })
            .retry(ExponentialBuilder::default())
            .await
    }

    /// Get transaction receipts for a block
    pub async fn get_block_receipts(
        &self,
        block_number: u64,
    ) -> anyhow::Result<Vec<TransactionReceipt>> {
        (|| async {
            self.provider
                .get_block_receipts(block_number.into())
                .await?
                .ok_or_else(|| anyhow::anyhow!("Block {block_number} receipts not found"))
        })
        .retry(ExponentialBuilder::default())
        .await
    }

    /// Get ERC20 contract operations for an address
    pub fn erc20(&self, address: Address) -> erc20::Erc20Ops<'_> {
        erc20::Erc20Ops::new(&self.provider, address)
    }

    /// Get HyperSwap V3 pool operations
    pub fn hyperswap(&self, address: Address) -> hyperswap::HyperswapOps<'_> {
        hyperswap::HyperswapOps::new(&self.provider, address)
    }

    /// Get Hyperbeat operations (erc4626, deposit_vault, redemption_vault, data_feed)
    pub fn hyperbeat(&self) -> hyperbeat::HyperbeatOps<'_> {
        hyperbeat::HyperbeatOps::new(&self.provider)
    }
}

#[cfg(test)]
mod tests {
    use crate::{schema::network::hyperevm::HyperEvm, types::Network};

    use super::*;

    fn get_test_provider() -> HyperEvmProvider {
        dotenv::dotenv().ok();
        let rpc_url = std::env::var("HYPEREVM_RPC_URL").expect("HYPEREVM_RPC_URL not set");
        HyperEvmProvider::new(&rpc_url)
    }

    #[tokio::test]
    async fn test_get_block() {
        let provider = get_test_provider();
        let block = provider.get_block(500000).await.unwrap();
        println!("{block:?}");
    }

    #[tokio::test]
    async fn test_erc20_ops() {
        let provider = get_test_provider();
        let address = HyperEvm::native_token();
        let name = provider.erc20(address).name().await.unwrap();
        let symbol = provider.erc20(address).symbol().await.unwrap();
        let decimals = provider.erc20(address).decimals().await.unwrap();
        println!("Token: {name} ({symbol}), decimals: {decimals}");
    }
}
