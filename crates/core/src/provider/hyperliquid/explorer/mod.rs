pub mod request;
pub mod response;
pub mod subscription;

#[cfg(test)]
mod tests {
    use super::request::*;
    use crate::provider::hyperliquid::{
        HttpClient, WsClient, explorer::subscription::ExplorerBlockSubscription,
    };

    #[tokio::test]
    async fn test_block_details() {
        let block_number = 715834789;
        // Then get block details
        let client = HttpClient::mainnet();
        let resp = client.explorer(BlockDetailsRequest { height: block_number }).await.unwrap();
        println!("block hash: {}", resp.block_details.hash);
        println!("block height: {}", resp.block_details.height);
        println!("block txs: {}", resp.block_details.txs.len());
        assert_eq!(resp.block_details.height, block_number);
    }

    #[tokio::test]
    async fn test_subscribe_explorer_block() {
        let mut client = WsClient::mainnet();
        client.connect_explorer().await.unwrap();
        let mut sub = client.subscribe_explorer(ExplorerBlockSubscription).await.unwrap();
        let msg = tokio::time::timeout(std::time::Duration::from_secs(10), sub.recv()).await;
        assert!(msg.is_ok(), "timeout waiting for message");
        let data = msg.unwrap().unwrap();
        println!("explorer blocks: {}", data.len());
        for block in data.iter().take(3) {
            println!("  height: {}, txs: {}", block.height, block.num_txs);
        }
    }
}
