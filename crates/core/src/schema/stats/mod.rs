use serde::{Deserialize, Serialize};

use crate::types::timeframe::Timeframe;

pub mod perp;
pub mod perp_asset;
pub mod pool;
pub mod token;
pub mod user;

/// Windowed data container with current and previous snapshots
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Windowed<K, S> {
    #[serde(flatten)]
    pub key: K,
    pub tf: Timeframe,
    pub updated_at: i64,
    pub current: S,
    pub previous: S,
}

#[cfg(feature = "datahub")]
mod dedup {
    use super::*;
    use std::{collections::HashMap, hash::Hash};

    /// Trait for extracting a hashable key from windowed data for deduplication.
    /// The key should include all identity fields (network, id, timeframe, etc.)
    pub trait DedupeKey {
        type Key<'a>: Eq + Hash
        where
            Self: 'a;
        fn dedup_key(&self, tf: &Timeframe) -> Self::Key<'_>;
    }

    /// Deduplicate windowed statistics, keeping the one with latest updated_at for each key.
    pub fn dedup_windowed<K, S>(statistics: &[Windowed<K, S>]) -> Vec<&Windowed<K, S>>
    where
        K: DedupeKey,
    {
        let mut map: HashMap<K::Key<'_>, &Windowed<K, S>> = HashMap::new();
        for s in statistics {
            let key = s.key.dedup_key(&s.tf);
            map.entry(key)
                .and_modify(|existing| {
                    if s.updated_at > existing.updated_at {
                        *existing = s;
                    }
                })
                .or_insert(s);
        }
        map.into_values().collect()
    }
}

#[cfg(feature = "datahub")]
pub use dedup::{DedupeKey, dedup_windowed};
