use satrin_core::postgres::{Exchange, PostgresDatabase, indexer::PerpInfo};

use crate::utils::cmc_get_token_info;

pub async fn hypercore_token_info_migrate() -> anyhow::Result<()> {
    let db = PostgresDatabase::get_indexer_db().await;

    if db.get_perp_info(Exchange::Hyperliquid, "FXS").await?.is_none() {
        db.insert_or_update_perp_info(&fxs_token_info().await?).await?;
    }

    if db.get_perp_info(Exchange::Hyperliquid, "NEIROETH").await?.is_none() {
        db.insert_or_update_perp_info(&neiroeth_token_info().await?).await?;
    }
    Ok(())
}

pub async fn hypercore_handle_unit_spot() -> anyhow::Result<()> {
    let db = PostgresDatabase::get_indexer_db().await;
    let tokens = db.get_hypercore_unit_like_token_metadata().await.unwrap();
    for token in tokens {
        let name = token.name;
        let name = name.replace("Unit", "").trim().to_string();

        db.update_token_metadata_name(token.chain, &token.address, &name).await?;
        db.update_token_statistic_name(token.chain, &token.address, &name).await?;
    }

    Ok(())
}

pub async fn fxs_token_info() -> anyhow::Result<PerpInfo> {
    let perp_info = cmc_get_token_info(6953, "FXS", false, Exchange::Hyperliquid).await?;
    Ok(perp_info)
}

pub async fn neiroeth_token_info() -> anyhow::Result<PerpInfo> {
    let perp_info = cmc_get_token_info(32461, "NEIROETH", false, Exchange::Hyperliquid).await?;
    Ok(perp_info)
}

#[cfg(test)]
mod tests {
    use satrin_core::postgres::{Chain, PostgresDatabase};
    use satrin_core::provider::{
        hyperliquid::{
            HttpClient,
            info::request::SpotMetaAndAssetCtxsRequest,
            types::{MAINNET_API_URL, MAINNET_RPC_WS_URL},
        },
        thirdparty::coinmarketcap::CoinMarketCapProvider,
    };

    #[tokio::test]
    async fn test_fxs_token_info() {
        dotenv::dotenv().ok();
        let api_keys = std::env::var("CMC_API_KEY").unwrap();
        let provider = CoinMarketCapProvider::from_comma_separated(&api_keys);
        let tokens = provider.search_tokens("NEIRO").await.unwrap();
        println!("{:?}", tokens);
    }

    #[tokio::test]
    async fn test_hypercore_handle_unit_spot() {
        dotenv::dotenv().ok();
        let db = PostgresDatabase::get_indexer_db().await;
        let tokens = db.get_hypercore_unit_like_token_metadata().await.unwrap();
        for token in tokens {
            let name = token.name;
            let name = name.replace("Unit", "").trim().to_string();

            db.update_token_metadata_name(token.chain, &token.address, &name).await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_refresh_hypercore_token_fullname() {
        dotenv::dotenv().ok();
        let db = PostgresDatabase::get_indexer_db().await;

        let client = HttpClient::new(MAINNET_API_URL, MAINNET_RPC_WS_URL);
        let spots_and_ctxs = client.info(SpotMetaAndAssetCtxsRequest).await.unwrap();
        let tokens = spots_and_ctxs.meta.tokens;

        for token in tokens {
            if let Some(token_fullname) = token.full_name {
                if token_fullname.starts_with("Unit ") {
                    println!("token {}: name: {}", token.name, token_fullname);
                    let name = token_fullname.replace("Unit ", "").trim().to_string();
                    let symbol = token.name.chars().skip(1).collect::<String>();
                    println!("symbol: {}, name: {}", symbol, name);
                    if let Err(e) = db
                        .update_token_metadata_name(
                            Chain::Hypercore,
                            &token.token_id,
                            &token_fullname,
                        )
                        .await
                    {
                        println!("error: {}", e);
                    }
                }
            }
        }
    }
}
