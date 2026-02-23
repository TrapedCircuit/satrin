use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_with::{DisplayFromStr, serde_as};
use yawc::frame::Frame;

use crate::websocket::types::{
    books::{WsBook, WsBookDiff},
    errors::{WsError, WsResult},
    subscription::{Subscription, SubscriptionId, Unsubscription},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum WsIn {
    Subscribe { subscription: Subscription },
    Unsubscribe { unsubscription: Unsubscription },
    Ping,
}

#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "message_type", content = "message", rename_all = "lowercase")]
pub enum WsOut {
    Subscribed {
        #[serde_as(as = "DisplayFromStr")]
        subscription_id: SubscriptionId,
        subscription_params: Value,
    },
    Unsubscribed {
        #[serde_as(as = "DisplayFromStr")]
        subscription_id: SubscriptionId,
    },
    Error {
        message: String,
    },
    Pong,
    L2Book(WsBook),
    BookDiff(WsBookDiff),
    UserNotification(WsUserNotification),
}

#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsUserNotification {
    #[serde_as(as = "DisplayFromStr")]
    pub subscription_id: SubscriptionId,
    pub notification: String,
}

impl WsOut {
    pub fn to_frame(&self) -> WsResult<Frame> {
        let json = serde_json::to_string(self)
            .map_err(|err| WsError::internal(format!("failed to serialize ws message: {err}")))?;
        Ok(Frame::text(json))
    }

    pub fn as_subscribed(&self) -> Option<(u128, Value)> {
        match self {
            Self::Subscribed { subscription_id, subscription_params } => {
                Some((*subscription_id, subscription_params.clone()))
            }
            _ => None,
        }
    }

    /// Returns the message type for metrics tracking
    pub const fn message_type(&self) -> &'static str {
        match self {
            Self::Subscribed { .. } => "subscribed",
            Self::Unsubscribed { .. } => "unsubscribed",
            Self::Error { .. } => "error",
            Self::Pong => "pong",
            Self::L2Book(_) => "l2book",
            Self::BookDiff(_) => "bookdiff",
            Self::UserNotification(_) => "user_notification",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ws_out() {
        let ws_out =
            WsOut::Subscribed { subscription_id: 1234567890, subscription_params: Value::Null };
        let serialized = serde_json::to_string(&ws_out).unwrap();
        println!("Serialized: {serialized}");

        let _deserialized: WsOut = serde_json::from_str(&serialized).unwrap();

        let ws_out = WsOut::Unsubscribed { subscription_id: 1234567890 };
        let serialized = serde_json::to_string(&ws_out).unwrap();
        println!("Serialized: {serialized}");

        let _deserialized: WsOut = serde_json::from_str(&serialized).unwrap();

        let ws_out = WsOut::Error { message: "Test error".to_string() };
        let serialized = serde_json::to_string(&ws_out).unwrap();
        println!("Serialized: {serialized}");

        let _deserialized: WsOut = serde_json::from_str(&serialized).unwrap();

        let ws_out = WsOut::Pong;
        let serialized = serde_json::to_string(&ws_out).unwrap();
        println!("Serialized: {serialized}");

        let _deserialized: WsOut = serde_json::from_str(&serialized).unwrap();

        let ws_out = WsOut::L2Book(WsBook {
            subscription_id: 1234567890,
            exchange: "hyperliquid".to_string(),
            market_id: "BTC-USD".to_string(),
            time: 1234567890,
            levels: [[].to_vec(), [].to_vec()],
            total_sz: [0.0, 0.0],
        });
        let serialized = serde_json::to_string(&ws_out).unwrap();
        println!("Serialized: {serialized}");

        let _deserialized: WsOut = serde_json::from_str(&serialized).unwrap();

        let ws_out = WsOut::BookDiff(WsBookDiff {
            subscription_id: 1234567890,
            exchange: "hyperliquid".to_string(),
            market_id: "BTC-USD".to_string(),
            time: 1234567890,
            mid_price: 0.0,
            depth_percentage: 0.0,
            price_range: [0.0, 0.0],
            bids: [].to_vec(),
            asks: [].to_vec(),
            total_sz: [0.0, 0.0],
        });
        let serialized = serde_json::to_string(&ws_out).unwrap();
        println!("Serialized: {serialized}");

        let _deserialized: WsOut = serde_json::from_str(&serialized).unwrap();
    }

    #[test]
    fn test_ws_in() {
        let ws_in = WsIn::Subscribe {
            subscription: Subscription::L2Book {
                exchange: "hyperliquid".to_string(),
                market_id: "BTC-USD".to_string(),
                n_sig_figs: Some(5),
                mantissa: Some(2),
            },
        };
        let serialized = serde_json::to_string(&ws_in).unwrap();
        println!("Serialized: {serialized}");

        let _deserialized: WsIn = serde_json::from_str(&serialized).unwrap();

        let ws_in =
            WsIn::Unsubscribe { unsubscription: Unsubscription { subscription_id: 1234567890 } };
        let serialized = serde_json::to_string(&ws_in).unwrap();
        println!("Serialized: {serialized}");

        let _deserialized: WsIn = serde_json::from_str(&serialized).unwrap();

        let ws_in = WsIn::Ping;
        let serialized = serde_json::to_string(&ws_in).unwrap();
        println!("Serialized: {serialized}");

        let _deserialized: WsIn = serde_json::from_str(&serialized).unwrap();
    }
}
