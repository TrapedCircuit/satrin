use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::str::FromStr;

/// Internal macro to define Timeframe enum and all its implementations
macro_rules! define_timeframes {
    ($(
        $variant:ident => {
            str: $str:literal,
            duration_ms: $duration_ms:expr,
            aliases: [$($alias:literal),*]
        }
    ),+ $(,)?) => {
        /// Supported timeframes for candle/portfolio data aggregation
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum Timeframe {
            $($variant),+
        }

        impl Serialize for Timeframe {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for Timeframe {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let s = String::deserialize(deserializer)?;
                Self::from_str(&s).map_err(serde::de::Error::custom)
            }
        }

        impl Timeframe {
            /// Get the interval string representation
            pub const fn as_str(&self) -> &'static str {
                match self {
                    $(Self::$variant => $str),+
                }
            }

            /// Get interval duration in milliseconds
            pub const fn duration_ms(&self) -> i64 {
                match self {
                    $(Self::$variant => $duration_ms),+
                }
            }

            /// Get interval duration in seconds
            pub const fn duration_secs(&self) -> i64 {
                self.duration_ms() / 1000
            }

            /// Get all supported timeframes
            pub const fn all() -> &'static [Timeframe] {
                &[$(Self::$variant),+]
            }
        }

        impl FromStr for Timeframe {
            type Err = String;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                match s.to_lowercase().as_str() {
                    $($str $(| $alias)* => Ok(Self::$variant),)+
                    _ => Err(format!("Invalid timeframe: {}", s)),
                }
            }
        }

        impl std::fmt::Display for Timeframe {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}", self.as_str())
            }
        }
    };
}

define_timeframes! {
    S1  => { str: "1s",  duration_ms: 1_000,         aliases: ["s1"] },
    S5  => { str: "5s",  duration_ms: 5_000,         aliases: ["s5"] },
    S15 => { str: "15s", duration_ms: 15_000,        aliases: ["s15"] },
    S30 => { str: "30s", duration_ms: 30_000,        aliases: ["s30"] },
    M1  => { str: "1m",  duration_ms: 60_000,        aliases: ["m1"] },
    M5  => { str: "5m",  duration_ms: 300_000,       aliases: ["m5"] },
    M15 => { str: "15m", duration_ms: 900_000,       aliases: ["m15"] },
    M30 => { str: "30m", duration_ms: 1_800_000,     aliases: ["m30"] },
    H1  => { str: "1h",  duration_ms: 3_600_000,     aliases: ["h1"] },
    H2  => { str: "2h",  duration_ms: 7_200_000,     aliases: ["h2"] },
    H4  => { str: "4h",  duration_ms: 14_400_000,    aliases: ["h4"] },
    H8  => { str: "8h",  duration_ms: 28_800_000,    aliases: ["h8"] },
    H12 => { str: "12h", duration_ms: 43_200_000,    aliases: ["h12"] },
    D1  => { str: "1d",  duration_ms: 86_400_000,    aliases: ["d1"] },
    D2  => { str: "2d",  duration_ms: 172_800_000,   aliases: ["d2"] },
    D3  => { str: "3d",  duration_ms: 259_200_000,   aliases: ["d3"] },
    D7  => { str: "7d",  duration_ms: 604_800_000,   aliases: ["d7", "1w", "w1"] },
    D30 => { str: "30d", duration_ms: 2_592_000_000, aliases: ["d30", "1mo"] },
}

/// Parse a timeframe string, returns None if invalid
pub fn tf(s: &str) -> Option<Timeframe> {
    s.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse() {
        // Primary format
        assert_eq!(tf("1s"), Some(Timeframe::S1));
        assert_eq!(tf("1m"), Some(Timeframe::M1));
        assert_eq!(tf("1h"), Some(Timeframe::H1));
        assert_eq!(tf("1d"), Some(Timeframe::D1));
        // Aliases
        assert_eq!(tf("1w"), Some(Timeframe::D7));
        assert_eq!(tf("1mo"), Some(Timeframe::D30));
        // Invalid
        assert_eq!(tf("invalid"), None);
    }

    #[test]
    fn test_duration() {
        assert_eq!(Timeframe::S1.duration_ms(), 1_000);
        assert_eq!(Timeframe::M1.duration_ms(), 60_000);
        assert_eq!(Timeframe::H1.duration_ms(), 3_600_000);
        assert_eq!(Timeframe::D1.duration_ms(), 86_400_000);
    }

    #[test]
    fn test_all_count() {
        assert_eq!(Timeframe::all().len(), 18);
    }

    #[test]
    fn test_serialize_deserialize() {
        let tf = Timeframe::D1;
        let serialized = serde_json::to_string(&tf).unwrap();
        assert_eq!(serialized, "\"1d\"");
        let deserialized: Timeframe = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized, tf);
    }
}
