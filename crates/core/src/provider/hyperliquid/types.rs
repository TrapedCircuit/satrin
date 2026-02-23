use serde::{Deserialize, Serialize};
use serde_json::Value;

// Hyperliquid API endpoints
pub const TESTNET_API_URL: &str = "https://api.hyperliquid-testnet.xyz";
pub const MAINNET_API_URL: &str = "https://api.hyperliquid.xyz";
pub const TESTNET_RPC_URL: &str = "https://rpc.hyperliquid-testnet.xyz";
pub const MAINNET_RPC_URL: &str = "https://rpc.hyperliquid.xyz";
pub const MAINNET_API_WS_URL: &str = "wss://api.hyperliquid.xyz/ws";
pub const TESTNET_API_WS_URL: &str = "wss://api.hyperliquid-testnet.xyz/ws";
pub const MAINNET_RPC_WS_URL: &str = "wss://rpc.hyperliquid.xyz/ws";
pub const TESTNET_RPC_WS_URL: &str = "wss://rpc.hyperliquid-testnet.xyz/ws";

pub trait HLRequest: Serialize {
    type Response: for<'de> Deserialize<'de>;

    fn to_request(self) -> Value;
}

pub trait HLSubscription: Serialize + Clone {
    type Message: for<'de> Deserialize<'de> + Send + 'static;

    /// The channel name for matching incoming messages
    fn channel() -> &'static str;

    /// Convert to subscription message
    fn to_subscription(&self) -> Value;

    /// Convert to unsubscription message
    fn to_unsubscription(&self) -> Value {
        let mut sub = self.to_subscription();
        if let Some(obj) = sub.as_object_mut() {
            obj.insert("method".to_string(), Value::String("unsubscribe".to_string()));
        }
        sub
    }
}
