use futures::{SinkExt, StreamExt};
use yawc::{
    WebSocket,
    frame::{Frame, OpCode},
};

use satrin_server::websocket::types::{
    subscription::{Subscription, Unsubscription},
    ws::{WsIn, WsOut},
};

#[tokio::main]
async fn main() {
    let url = std::env::var("URL").unwrap_or_else(|_| "ws://localhost:8080/ws".to_string());
    let mut client = WebSocket::connect(url.parse().unwrap()).await.expect("connection");

    let exchange = "hyperliquid";
    let market_id = "BTC";

    let _subscription = Subscription::L2Book {
        exchange: exchange.to_string(),
        market_id: market_id.to_string(),
        n_sig_figs: Some(5),
        mantissa: None,
    };

    let subscription = Subscription::BookDiff {
        exchange: exchange.to_string(),
        market_id: market_id.to_string(),
        depth_percentage: Some(5),
    };

    let ws_in = WsIn::Subscribe { subscription };
    let payload = serde_json::to_string(&ws_in).expect("serialize");
    println!("Sending subscription: {payload}");
    let _ = client.send(Frame::text(payload)).await;

    let subscribed = client.next().await.unwrap();
    let subscribed = serde_json::from_slice::<WsOut>(subscribed.payload()).unwrap();
    let subscribed = subscribed.as_subscribed().unwrap();

    println!("Subscribed: {subscribed:?}");

    let unsubscription =
        WsIn::Unsubscribe { unsubscription: Unsubscription { subscription_id: subscribed.0 } };
    let mut count = 0;

    let mut itvl = tokio::time::interval(tokio::time::Duration::from_secs(1));
    loop {
        tokio::select! {
            frame = client.next() => {
                if frame.is_none() {
                    println!("Disconnected");
                    break;
                }

                let frame = frame.unwrap();
                let (opcode, body) = (frame.opcode(), frame.payload());
                match opcode {
                    OpCode::Text | OpCode::Binary => {
                        let _ws_out = serde_json::from_slice::<WsOut>(body).unwrap();

                        if let WsOut::BookDiff { .. } = &_ws_out {
                            println!("bookdiff received");
                        }

                        if let WsOut::L2Book { .. } = &_ws_out {
                            println!("l2book received");
                        }

                        if let WsOut::Error { .. } = &_ws_out {
                            println!("error received");
                        }

                        if let WsOut::Pong = &_ws_out {
                            println!("pong received");
                        }

                        if let WsOut::Unsubscribed { .. } = &_ws_out {
                            println!("unsubscribed received {:?}", _ws_out);
                            break;
                        }

                        if count == 10 {
                            let payload = serde_json::to_string(&unsubscription).expect("serialize");
                            println!("Sending unsubscription: {payload}");
                            let _ = client.send(Frame::text(payload)).await;
                            println!("Unsubscribed");
                            count = 0;
                        }
                        count += 1;
                    }
                    OpCode::Pong => {
                        println!("Pong received");
                    }
                    OpCode::Close => {
                        println!("Server closed connection");
                        break;
                    }
                    _ => {}
                }
            }
            _ = itvl.tick() => {
                let wsin = WsIn::Ping;
                let payload = serde_json::to_string(&wsin).expect("serialize");
                let ws_ping = Frame::text(payload);
                if let Err(e) = client.send(ws_ping).await {
                    println!("Failed to send ping: {}", e);
                } else {
                    println!("Ping sent");
                }
            }
        }
    }
}
