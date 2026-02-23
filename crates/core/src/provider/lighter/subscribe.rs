//! Lighter WebSocket subscription types.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

const WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";

#[derive(Debug, Clone, Deserialize)]
pub struct MarketStats {
    pub market_id: u64,
    pub mark_price: String,
    pub open_interest: String,
    pub last_trade_price: String,
    pub current_funding_rate: String,
    pub daily_quote_token_volume: f64,
}

#[derive(Debug, Clone, Serialize)]
struct SubscribeMsg {
    #[serde(rename = "type")]
    msg_type: String,
    channel: String,
}

/// One-shot: connect and get market stats.
pub async fn connect_and_get_market_stats() -> anyhow::Result<HashMap<String, MarketStats>> {
    use futures::{SinkExt, StreamExt};
    use yawc::{
        WebSocket,
        frame::{Frame, OpCode},
    };

    let mut ws = WebSocket::connect(WS_URL.parse()?).await?;
    let _ = ws.next().await.ok_or(anyhow::anyhow!("no message"))?;

    let payload =
        SubscribeMsg { msg_type: "subscribe".to_string(), channel: "market_stats/all".to_string() };
    ws.send(Frame::text(serde_json::to_vec(&payload)?)).await?;

    while let Some(frame) = ws.next().await {
        match frame.opcode() {
            OpCode::Text | OpCode::Binary => {
                #[derive(Deserialize)]
                struct Resp {
                    #[serde(default)]
                    market_stats: Option<HashMap<String, MarketStats>>,
                    #[serde(rename = "type")]
                    msg_type: String,
                }
                if let Ok(resp) = serde_json::from_slice::<Resp>(frame.payload()) &&
                    resp.msg_type == "subscribed/market_stats" &&
                    let Some(stats) = resp.market_stats
                {
                    return Ok(stats);
                }
            }
            OpCode::Close => anyhow::bail!("connection closed"),
            _ => {}
        }
    }
    anyhow::bail!("no market stats received")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore]
    async fn test_get_market_stats() {
        let stats = connect_and_get_market_stats().await.unwrap();
        println!("got {} markets", stats.len());
        assert!(!stats.is_empty());
    }

    #[tokio::test]
    #[ignore]
    async fn test_subscribe_via_client() {
        let client = crate::provider::lighter::WsClient::connect().await.unwrap();
        let mut sub = client.subscribe_market_stats().await.unwrap();
        let msg = tokio::time::timeout(std::time::Duration::from_secs(10), sub.recv()).await;
        assert!(msg.is_ok());
        println!("got {} markets via client", msg.unwrap().unwrap().len());
    }
}
