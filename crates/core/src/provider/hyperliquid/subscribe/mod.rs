pub mod request;
pub mod response;

#[cfg(test)]
mod tests {
    use super::request::AllDexsAssetCtxsSubscription;
    use crate::provider::hyperliquid::{
        HttpClient, WsClient,
        explorer::subscription::{ExplorerBlockSubscription, ExplorerTxsSubscription},
        info::request::AllPerpMetasRequest,
    };
    use std::time::Duration;

    #[tokio::test]
    async fn test_subscribe_webdata3() {
        let mut client = WsClient::mainnet();
        let http_client = HttpClient::mainnet();
        client.connect().await.unwrap();
        let resp = http_client.info(AllPerpMetasRequest).await.unwrap();
        let metas = resp.into_iter().map(|v| v.universe).collect::<Vec<_>>();
        let mut sub = client.subscribe(AllDexsAssetCtxsSubscription).await.unwrap();
        let msg = tokio::time::timeout(Duration::from_secs(10), sub.recv()).await;
        assert!(msg.is_ok());
        let data = msg.unwrap().unwrap();
        let mut ctxs_by_dex = data.ctxs;

        let mut metas_by_dex = metas
            .into_iter()
            .map(|v| {
                let first = v.first().unwrap();
                let dex = first.get_dex_name();
                (dex.to_string(), v)
            })
            .collect::<Vec<_>>();

        metas_by_dex.sort_by_key(|(dex, _)| dex.clone());
        ctxs_by_dex.sort_by_key(|(dex, _)| dex.clone());

        let mut arr = vec![];
        for ((_, metas), (_, ctxs)) in metas_by_dex.iter().zip(ctxs_by_dex.iter()) {
            let t = metas.iter().zip(ctxs.iter()).collect::<Vec<_>>();

            arr.push(t);
        }

        let mut file = std::fs::File::create("webdata3_2.json").unwrap();
        serde_json::to_writer_pretty(&mut file, &arr).unwrap();
    }

    #[tokio::test]
    async fn test_subscribe_webdata3_2() {
        let mut client = WsClient::mainnet();
        client.connect().await.unwrap();
        let mut sub = client.subscribe(AllDexsAssetCtxsSubscription).await.unwrap();
        while let Some(data) = sub.recv().await {
            println!("webdata3 dexs: {}", data.ctxs.len());
            for (dex, ctxs) in &data.ctxs {
                println!("  {}: {:#?}", dex, ctxs);
            }
        }
    }

    #[tokio::test]
    async fn test_unsubscribe() {
        let mut client = WsClient::mainnet();
        client.connect().await.unwrap();

        // Subscribe
        let mut sub = client.subscribe(AllDexsAssetCtxsSubscription).await.unwrap();

        // Receive one message to confirm subscription works
        let msg = tokio::time::timeout(Duration::from_secs(10), sub.recv()).await;
        assert!(msg.is_ok(), "should receive message");
        println!("received first message");

        // Drop subscription - should trigger automatic unsubscribe
        drop(sub);
        println!("dropped subscription, unsubscribe should be sent");

        // Give some time for the unsubscribe to be processed
        tokio::time::sleep(Duration::from_millis(500)).await;

        // Manual unsubscribe test
        client.unsubscribe(AllDexsAssetCtxsSubscription).await.unwrap();
        println!("manual unsubscribe sent");

        println!("unsubscribe test passed!");
    }

    #[tokio::test]
    async fn test_multiple_subscriptions() {
        let mut client = WsClient::mainnet();
        client.connect().await.unwrap();
        client.connect_explorer().await.unwrap();

        // Subscribe to multiple channels simultaneously
        let mut sub1 = client.subscribe(AllDexsAssetCtxsSubscription).await.unwrap();
        let mut sub2 = client.subscribe_explorer(ExplorerBlockSubscription).await.unwrap();
        let mut sub3 = client.subscribe_explorer(ExplorerTxsSubscription).await.unwrap();

        println!("subscribed to 2 channels");

        // Use tokio::select to receive from both
        let mut received_webdata = false;
        let mut received_explorer = false;
        let mut received_explorer_txs = false;

        let timeout = tokio::time::sleep(Duration::from_secs(10));
        tokio::pin!(timeout);

        loop {
            tokio::select! {
                msg = sub1.recv(), if !received_webdata => {
                    if let Some(data) = msg {
                        println!("webdata3: {} dexs", data.ctxs.len());
                        received_webdata = true;
                    }
                }
                msg = sub2.recv(), if !received_explorer => {
                    if let Some(data) = msg {
                        println!("explorer: {} blocks", data.len());
                        received_explorer = true;
                    }
                }
                msg = sub3.recv(), if !received_explorer_txs => {
                    if let Some(data) = msg {
                        println!("explorer: {} txs", data.len());
                        received_explorer_txs = true;
                    }
                }
                _ = &mut timeout => {
                    break;
                }
            }

            if received_webdata && received_explorer && received_explorer_txs {
                break;
            }
        }

        assert!(received_webdata, "should receive webdata");
        assert!(received_explorer, "should receive explorer blocks");
        assert!(received_explorer_txs, "should receive explorer txs");

        // Drop both - should trigger unsubscribes
        drop(sub1);
        drop(sub2);
        drop(sub3);

        println!("multiple subscriptions test passed!");
    }
}
