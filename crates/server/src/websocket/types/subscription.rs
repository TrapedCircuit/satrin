use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_with::{DisplayFromStr, serde_as};

#[derive(Deserialize, Serialize, Debug, PartialEq, Eq, Clone, Hash)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Subscription {
    Trades { exchange: String, market_id: String },
    L2Book { exchange: String, market_id: String, n_sig_figs: Option<u32>, mantissa: Option<u32> },
    BookDiff { exchange: String, market_id: String, depth_percentage: Option<u64> },
    UserNotifications { user_id: String },
}

impl Subscription {
    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).unwrap()
    }

    pub const fn tag(&self) -> &'static str {
        match self {
            Self::Trades { .. } => "trades",
            Self::L2Book { .. } => "l2book",
            Self::BookDiff { .. } => "bookdiff",
            Self::UserNotifications { .. } => "user_notifications",
        }
    }
}

#[serde_as]
#[derive(Deserialize, Serialize, Debug, PartialEq, Eq, Clone)]
#[serde(rename_all = "lowercase")]
pub struct Unsubscription {
    #[serde_as(as = "DisplayFromStr")]
    pub subscription_id: SubscriptionId,
}

pub type SubscriptionId = u128;

impl Subscription {
    pub fn new_id() -> SubscriptionId {
        uuid::Uuid::new_v4().as_u128()
    }
}

#[cfg(test)]
mod tests {
    use crate::websocket::types::subscription::{Subscription, Unsubscription};

    #[test]
    fn test_unsubscription() {
        let unsubscription = Unsubscription { subscription_id: 1234567890 };
        let serialized = serde_json::to_string(&unsubscription).unwrap();
        assert_eq!(serialized, "{\"subscriptionId\":\"1234567890\"}");

        let deserialized: Unsubscription = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized.subscription_id, 1234567890);
    }

    #[test]
    fn test_subscription_tag() {
        let trades = Subscription::Trades {
            exchange: "hyperliquid".to_string(),
            market_id: "BTC-USD".to_string(),
        };
        assert_eq!(trades.tag(), "trades");

        let l2book = Subscription::L2Book {
            exchange: "hyperliquid".to_string(),
            market_id: "ETH-USD".to_string(),
            n_sig_figs: Some(3),
            mantissa: Some(2),
        };
        assert_eq!(l2book.tag(), "l2book");

        let bookdiff = Subscription::BookDiff {
            exchange: "hyperliquid".to_string(),
            market_id: "SOL-USD".to_string(),
            depth_percentage: Some(10),
        };
        assert_eq!(bookdiff.tag(), "bookdiff");

        let notifications = Subscription::UserNotifications {
            user_id: "9c5939ec-5c53-4a1e-b3f5-3c0c46e2a4d2".into(),
        };
        assert_eq!(notifications.tag(), "user_notifications");
    }
}
