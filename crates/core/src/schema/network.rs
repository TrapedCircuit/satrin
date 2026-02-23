use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as DeError};

use crate::types::{Exchange, Network};

/// Const string equality check
const fn const_str_equal(a: &str, b: &str) -> bool {
    let a = a.as_bytes();
    let b = b.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[macro_use]
mod macros {
    /// Generate impl block for Networks
    /// To add a new Network, just add one line in the macro invocation
    macro_rules! impl_networks {
        (
            $(
                $(#[$attr:meta])*
                $variant:ident => $network_ty:ty
            ),* $(,)?
        ) => {
            impl Networks {
                pub const fn chain_id(&self) -> u32 {
                    *self as u32
                }

                pub const fn from_chain_id(id: u32) -> Option<Self> {
                    match id {
                        $(
                            $(#[$attr])*
                            <$network_ty as Network>::CHAIN_ID => Some(Networks::$variant),
                        )*
                        _ => None,
                    }
                }

                pub const fn from_chain_name(name: &str) -> Option<Self> {
                    $(
                        $(#[$attr])*
                        if const_str_equal(name, <$network_ty as Network>::CHAIN_NAME) {
                            return Some(Networks::$variant);
                        }
                    )*
                    None
                }

                pub const fn as_str(self) -> &'static str {
                    match self {
                        $(
                            $(#[$attr])*
                            Networks::$variant => <$network_ty as Network>::CHAIN_NAME,
                        )*
                    }
                }
            }
        };
    }

    /// Generate impl block for Exchanges
    /// To add a new Exchange, just add one line in the macro invocation
    macro_rules! impl_exchanges {
        (
            $(
                $(#[$attr:meta])*
                $variant:ident => $exchange_ty:ty
            ),* $(,)?
        ) => {
            impl Exchanges {
                pub const fn exchange_id(&self) -> u32 {
                    *self as u32
                }

                pub const fn from_exchange_id(id: u32) -> Option<Self> {
                    match id {
                        $(
                            $(#[$attr])*
                            <$exchange_ty as Exchange>::EXCHANGE_ID => Some(Exchanges::$variant),
                        )*
                        _ => None,
                    }
                }

                pub const fn from_exchange_name(name: &str) -> Option<Self> {
                    $(
                        $(#[$attr])*
                        if const_str_equal(name, <$exchange_ty as Exchange>::EXCHANGE_NAME) {
                            return Some(Exchanges::$variant);
                        }
                    )*
                    None
                }

                pub const fn get_chain_name(self) -> &'static str {
                    match self {
                        $(
                            $(#[$attr])*
                            Exchanges::$variant => <<$exchange_ty as Exchange>::Network as Network>::CHAIN_NAME,
                        )*
                    }
                }

                pub const fn get_chain_id(self) -> u32 {
                    match self {
                        $(
                            $(#[$attr])*
                            Exchanges::$variant => <<$exchange_ty as Exchange>::Network as Network>::CHAIN_ID,
                        )*
                    }
                }

                pub const fn get_chain(self) -> Option<Networks> {
                    Networks::from_chain_id(self.get_chain_id())
                }

                pub const fn as_str(self) -> &'static str {
                    match self {
                        $(
                            $(#[$attr])*
                            Exchanges::$variant => <$exchange_ty as Exchange>::EXCHANGE_NAME,
                        )*
                    }
                }
            }
        };
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum Networks {
    #[cfg(feature = "solana")]
    Solana = 0,
    #[cfg(feature = "hyperliquid")]
    HyperCore = 1,
    #[cfg(feature = "hyperevm")]
    HyperEvm = 2,
    #[cfg(feature = "lighter")]
    Lighter = 3,

    #[cfg(test)]
    TestNetwork = 999,
}

impl Serialize for Networks {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Networks {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::from_chain_name(&s).ok_or_else(|| D::Error::custom(format!("unknown network: {}", s)))
    }
}

// To add a new Network: `#[cfg(...)] Variant => module::Type,`
impl_networks! {
    #[cfg(feature = "solana")]
    Solana => solana::Solana,
    #[cfg(feature = "hyperliquid")]
    HyperCore => hyperliquid::HyperCore,
    #[cfg(feature = "hyperevm")]
    HyperEvm => hyperevm::HyperEvm,
    #[cfg(feature = "lighter")]
    Lighter => lighter::Lighter,
    #[cfg(test)]
    TestNetwork => test::TestNetwork,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum Exchanges {
    #[cfg(feature = "hyperliquid")]
    HyperLiquid = 0,
    #[cfg(feature = "lighter")]
    Lighter = 1,
    #[cfg(feature = "solana")]
    PumpFun = 2,
    #[cfg(feature = "solana")]
    PumpSwap = 3,
    #[cfg(feature = "solana")]
    MeteoraDLMM = 4,
    #[cfg(feature = "hyperliquid")]
    TradeXYZ = 5,
    #[cfg(feature = "hyperliquid")]
    TradeFLX = 6,
    #[cfg(feature = "hyperliquid")]
    TradeHYNA = 7,
    #[cfg(feature = "hyperliquid")]
    TradeVNTL = 8,
    #[cfg(feature = "hyperliquid")]
    TradeKM = 9,
    #[cfg(feature = "hyperevm")]
    HyperSwapV3 = 10,
    #[cfg(feature = "hyperliquid")]
    TradeABCD = 11,
    #[cfg(feature = "hyperliquid")]
    TradeCash = 12,

    #[cfg(test)]
    TestExchange = 999,
}

impl Serialize for Exchanges {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Exchanges {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::from_exchange_name(&s)
            .ok_or_else(|| D::Error::custom(format!("unknown exchange: {}", s)))
    }
}

// To add a new Exchange: `#[cfg(...)] Variant => module::Type,`
impl_exchanges! {
    #[cfg(feature = "hyperliquid")]
    HyperLiquid => hyperliquid::Hyperliquid,
    #[cfg(feature = "lighter")]
    Lighter => lighter::Lighter,
    #[cfg(feature = "solana")]
    PumpFun => solana::PumpFun,
    #[cfg(feature = "solana")]
    PumpSwap => solana::PumpSwap,
    #[cfg(feature = "solana")]
    MeteoraDLMM => solana::MeteoraDLMM,
    #[cfg(feature = "hyperliquid")]
    TradeXYZ => hyperliquid::TradeXYZ,
    #[cfg(feature = "hyperliquid")]
    TradeFLX => hyperliquid::TradeFLX,
    #[cfg(feature = "hyperliquid")]
    TradeHYNA => hyperliquid::TradeHYNA,
    #[cfg(feature = "hyperliquid")]
    TradeVNTL => hyperliquid::TradeVNTL,
    #[cfg(feature = "hyperliquid")]
    TradeKM => hyperliquid::TradeKM,
    #[cfg(feature = "hyperevm")]
    HyperSwapV3 => hyperevm::HyperSwapV3,
    #[cfg(feature = "hyperliquid")]
    TradeABCD => hyperliquid::TradeABCD,
    #[cfg(feature = "hyperliquid")]
    TradeCash => hyperliquid::TradeCash,
    #[cfg(test)]
    TestExchange => test::TestExchange,
}

#[cfg(feature = "solana")]
pub mod solana {
    use crate::{
        schema::network::{Exchanges, Networks},
        types::{Exchange, Network},
    };
    use solana_sdk::pubkey::Pubkey;
    use solana_signature::Signature;

    /// Solana Network
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct Solana;

    pub const SOL: Pubkey = solana_sdk::pubkey!("So11111111111111111111111111111111111111112");

    impl Network for Solana {
        type Address = Pubkey;
        type Signature = Signature;
        /// Solana Transaction Hash is the first signature of a bunch of signatures
        type TransactionHash = Signature;
        type TokenID = Self::Address;

        const CHAIN_NAME: &'static str = "solana";
        const CHAIN_ID: u32 = Networks::Solana as u32;

        fn native_token() -> Self::TokenID {
            SOL
        }
    }

    /// PumpFun Exchange
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct PumpFun;

    impl Exchange for PumpFun {
        type Network = Solana;

        const EXCHANGE_NAME: &'static str = "pumpfun";
        const EXCHANGE_ID: u32 = Exchanges::PumpFun as u32;
    }

    /// PumpSwap Exchange
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct PumpSwap;

    impl Exchange for PumpSwap {
        type Network = Solana;

        const EXCHANGE_NAME: &'static str = "pumpswap";
        const EXCHANGE_ID: u32 = Exchanges::PumpSwap as u32;
    }

    /// Meteora DLMM Exchange
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct MeteoraDLMM;

    impl Exchange for MeteoraDLMM {
        type Network = Solana;

        const EXCHANGE_NAME: &'static str = "meteora_dlmm";
        const EXCHANGE_ID: u32 = Exchanges::MeteoraDLMM as u32;
    }
}

#[cfg(feature = "hyperliquid")]
pub mod hyperliquid {
    use alloy::{primitives::Address, signers::Signature};

    use crate::{
        schema::network::{Exchanges, Networks},
        types::{Exchange, Network},
    };

    /// HyperCore Network
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct HyperCore;

    impl HyperCore {
        const USDC: &'static str = "usdc";
    }

    impl Network for HyperCore {
        type Address = Address;
        type Signature = Signature;
        /// HyperCore transaction hash is a string, not a TxHash
        type TransactionHash = String;
        type TokenID = String;

        const CHAIN_NAME: &'static str = "hypercore";
        const CHAIN_ID: u32 = Networks::HyperCore as u32;

        fn native_token() -> Self::TokenID {
            Self::USDC.to_string()
        }
    }

    /// HyperLiquid Exchange
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct Hyperliquid;

    impl Exchange for Hyperliquid {
        type Network = HyperCore;

        const EXCHANGE_NAME: &'static str = "hyperliquid";
        const EXCHANGE_ID: u32 = Exchanges::HyperLiquid as u32;
    }

    /// TradeXYZ Exchange
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct TradeXYZ;

    impl Exchange for TradeXYZ {
        type Network = HyperCore;

        const EXCHANGE_NAME: &'static str = "xyz";
        const EXCHANGE_ID: u32 = Exchanges::TradeXYZ as u32;
    }

    /// FLX Exchange
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct TradeFLX;

    impl Exchange for TradeFLX {
        type Network = HyperCore;

        const EXCHANGE_NAME: &'static str = "flx";
        const EXCHANGE_ID: u32 = Exchanges::TradeFLX as u32;
    }

    /// HYNA Exchange
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct TradeHYNA;

    impl Exchange for TradeHYNA {
        type Network = HyperCore;

        const EXCHANGE_NAME: &'static str = "hyna";
        const EXCHANGE_ID: u32 = Exchanges::TradeHYNA as u32;
    }

    /// VNTL Exchange
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct TradeVNTL;

    impl Exchange for TradeVNTL {
        type Network = HyperCore;

        const EXCHANGE_NAME: &'static str = "vntl";
        const EXCHANGE_ID: u32 = Exchanges::TradeVNTL as u32;
    }

    /// KM Exchange
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct TradeKM;

    impl Exchange for TradeKM {
        type Network = HyperCore;

        const EXCHANGE_NAME: &'static str = "km";
        const EXCHANGE_ID: u32 = Exchanges::TradeKM as u32;
    }

    /// TradeABCD
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct TradeABCD;

    impl Exchange for TradeABCD {
        type Network = HyperCore;

        const EXCHANGE_NAME: &'static str = "abcd";
        const EXCHANGE_ID: u32 = Exchanges::TradeABCD as u32;
    }

    /// TradeCash
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct TradeCash;

    impl Exchange for TradeCash {
        type Network = HyperCore;

        const EXCHANGE_NAME: &'static str = "cash";
        const EXCHANGE_ID: u32 = Exchanges::TradeCash as u32;
    }
}

#[cfg(feature = "hyperevm")]
pub mod hyperevm {
    use alloy::{
        primitives::{Address, TxHash, address},
        signers::Signature,
    };

    use crate::{
        schema::network::{Exchanges, Networks},
        types::{Exchange, Network},
    };

    /// HyperEvm Network
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct HyperEvm;

    impl HyperEvm {
        const HYPE: Address = address!("5555555555555555555555555555555555555555");
    }

    impl Network for HyperEvm {
        type Address = Address;
        type Signature = Signature;
        type TransactionHash = TxHash;
        type TokenID = Self::Address;

        const CHAIN_NAME: &'static str = "hyperevm";
        const CHAIN_ID: u32 = Networks::HyperEvm as u32;

        fn native_token() -> Self::TokenID {
            Self::HYPE
        }
    }

    /// HyperSwapV3
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct HyperSwapV3;

    impl Exchange for HyperSwapV3 {
        type Network = HyperEvm;

        const EXCHANGE_NAME: &'static str = "hyperswapv3";
        const EXCHANGE_ID: u32 = Exchanges::HyperSwapV3 as u32;
    }
}

#[cfg(feature = "lighter")]
pub mod lighter {
    use alloy::{
        primitives::{Address, TxHash},
        signers::Signature,
    };

    use crate::{
        schema::network::{Exchanges, Networks},
        types::{Exchange, Network},
    };

    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct Lighter;

    impl Lighter {
        const USDC: &'static str = "usdc";
    }

    impl Network for Lighter {
        type Address = Address;
        type Signature = Signature;
        type TransactionHash = TxHash;
        type TokenID = String;

        const CHAIN_NAME: &'static str = "lighter";
        const CHAIN_ID: u32 = Networks::Lighter as u32;

        fn native_token() -> Self::TokenID {
            Self::USDC.to_string()
        }
    }

    impl Exchange for Lighter {
        type Network = Lighter;

        const EXCHANGE_NAME: &'static str = "lighter";
        const EXCHANGE_ID: u32 = Exchanges::Lighter as u32;
    }
}

#[cfg(test)]
pub mod test {
    use crate::{
        schema::network::{Exchanges, Networks},
        types::{Exchange, Network},
    };

    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct TestNetwork;

    impl Network for TestNetwork {
        type Address = String;
        type Signature = String;
        type TransactionHash = String;
        type TokenID = String;

        const CHAIN_NAME: &'static str = "test_network";
        const CHAIN_ID: u32 = Networks::TestNetwork as u32;

        fn native_token() -> Self::TokenID {
            "test_token".to_string()
        }
    }

    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct TestExchange;

    impl Exchange for TestExchange {
        type Network = TestNetwork;

        const EXCHANGE_NAME: &'static str = "test_exchange";
        const EXCHANGE_ID: u32 = Exchanges::TestExchange as u32;
    }
}
