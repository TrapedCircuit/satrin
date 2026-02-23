pub mod map;
// pub mod merkle;

use map::{MemoryMap, MemorySingleton};
use parking_lot::Mutex;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::HashMap,
    hash::Hash,
    sync::{Arc, OnceLock},
};

use super::Store;

type MemoryDBInner = Arc<Mutex<HashMap<Vec<u8>, Vec<u8>>>>;

#[derive(Clone, Default)]
pub struct MemoryDB {
    inner: MemoryDBInner,
}

impl Store for MemoryDB {
    type Map<K, V>
        = MemoryMap<K, V>
    where
        K: Serialize + DeserializeOwned + Clone + Send + Sync + Eq + Hash,
        V: Serialize + DeserializeOwned + Clone + Send + Sync;

    type Singleton<T>
        = MemorySingleton<T>
    where
        T: Serialize + DeserializeOwned + Clone + Send + Sync;

    fn open() -> Self {
        static DB: OnceLock<MemoryDB> = OnceLock::new();
        DB.get_or_init(MemoryDB::default).clone()
    }

    fn open_map<K, V>(prefix: impl AsRef<str>) -> Self::Map<K, V>
    where
        K: Serialize + DeserializeOwned + Clone + Send + Sync + Eq + Hash,
        V: Serialize + DeserializeOwned + Clone + Send + Sync,
    {
        let db = Self::open();

        MemoryMap::new(db.inner.clone(), prefix.as_ref())
    }

    fn open_singleton<T>(prefix: impl AsRef<str>) -> Self::Singleton<T>
    where
        T: Serialize + DeserializeOwned + Clone + Send + Sync,
    {
        let db = Self::open();

        MemorySingleton::new(db.inner.clone(), prefix.as_ref())
    }
}
