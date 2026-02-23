use serde::{Serialize, de::DeserializeOwned};

use crate::datahub::store::error::EmbeddedStoreError;

use super::map::Map;

pub trait Singleton<T>: Clone
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync,
{
    fn load(&self) -> Result<Option<T>, EmbeddedStoreError>;

    fn save(&self, value: T) -> Result<(), EmbeddedStoreError>;
}

impl<M, T> Singleton<T> for M
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync,
    M: Map<(), T>,
{
    fn load(&self) -> Result<Option<T>, EmbeddedStoreError> {
        self.get(&())
    }

    fn save(&self, value: T) -> Result<(), EmbeddedStoreError> {
        self.insert((), value)
    }
}
