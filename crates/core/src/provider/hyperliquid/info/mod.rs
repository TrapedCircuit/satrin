pub mod request;
pub mod response;

#[cfg(test)]
mod tests {
    use super::request::*;
    use crate::provider::hyperliquid::HttpClient;

    #[tokio::test]
    async fn test_spot_meta_and_asset_ctxs() {
        let client = HttpClient::mainnet();
        let resp = client.info(SpotMetaAndAssetCtxsRequest).await.unwrap();
        println!("spot tokens: {}", resp.meta.tokens.len());
        println!("spot universe: {}", resp.meta.universe.len());
        println!("spot asset_ctxs: {}", resp.asset_ctxs.len());
        assert!(!resp.meta.tokens.is_empty());

        let mut file = std::fs::File::create("spot_meta_and_asset_ctxs.json").unwrap();
        serde_json::to_writer_pretty(&mut file, &resp).unwrap();
    }

    #[tokio::test]
    async fn test_spot_meta() {
        let client = HttpClient::mainnet();
        let resp = client.info(SpotMetaRequest).await.unwrap();
        println!("spot tokens: {}", resp.tokens.len());
        println!("spot universe: {}", resp.universe.len());
        assert!(!resp.tokens.is_empty());
    }

    #[tokio::test]
    async fn test_token_details() {
        let client = HttpClient::mainnet();
        // First get a valid token ID from spot meta
        let spot_meta = client.info(SpotMetaRequest).await.unwrap();
        let token = spot_meta.tokens.first().unwrap();
        println!("testing token: {} (id: {})", token.name, token.token_id);

        let resp = client.info(TokenDetailsRequest::new(&token.token_id)).await.unwrap();
        println!("token name: {}", resp.name);
        println!("token mark_px: {}", resp.mark_px);
        assert!(!resp.name.is_empty());
    }

    #[tokio::test]
    async fn test_perps_meta_and_asset_ctxs() {
        let client = HttpClient::mainnet();
        let resp = client.info(PerpsMetaAndAssetCtxsRequest).await.unwrap();
        let mut file = std::fs::File::create("perps_meta_and_asset_ctxs.json").unwrap();
        serde_json::to_writer_pretty(&mut file, &resp).unwrap();
        println!("perps universe: {}", resp.meta.universe.len());
        println!("perps asset_ctxs: {}", resp.asset_ctxs.len());
        assert!(!resp.meta.universe.is_empty());
    }

    #[tokio::test]
    async fn test_perps_meta() {
        let client = HttpClient::mainnet();
        let resp = client.info(PerpsMetaRequest).await.unwrap();
        println!("perps universe: {}", resp.universe.len());
        assert!(!resp.universe.is_empty());
    }

    #[tokio::test]
    async fn test_all_perp_metas() {
        let client = HttpClient::mainnet();
        let resp = client.info(AllPerpMetasRequest).await.unwrap();
        println!("all perp metas count: {}", resp.len());
        for meta in &resp {
            println!("  dex universe count: {}", meta.universe.len());
        }
        let mut file = std::fs::File::create("all_perp_metas.json").unwrap();
        serde_json::to_writer_pretty(&mut file, &resp).unwrap();
        assert!(!resp.is_empty());
    }

    #[tokio::test]
    async fn test_all_mids() {
        let client = HttpClient::mainnet();
        let resp = client.info(AllMidsRequest).await.unwrap();
        let btc_mid = resp.get_mid("BTC");
        let eth_mid = resp.get_mid("ETH");
        println!("BTC mid: {:?}", btc_mid);
        println!("ETH mid: {:?}", eth_mid);
        assert!(btc_mid.is_some());
        assert!(eth_mid.is_some());
    }
}
