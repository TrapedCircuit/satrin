use serde::{Serialize, de::DeserializeOwned};
use std::{
    borrow::{Borrow, Cow},
    hash::Hash,
};

use crate::datahub::store::error::EmbeddedStoreError;

pub trait Map<
    K: Serialize + DeserializeOwned + Clone + Send + Sync + Eq + Hash,
    V: Serialize + DeserializeOwned + Clone + Send + Sync,
>: Clone
{
    type Iterator<'a>: Iterator<Item = (Cow<'a, K>, Cow<'a, V>)>
    where
        K: 'a,
        V: 'a,
        Self: 'a;

    fn insert(&self, key: K, value: V) -> Result<(), EmbeddedStoreError>;

    fn get<Q>(&self, key: &Q) -> Result<Option<V>, EmbeddedStoreError>
    where
        K: Borrow<Q>,
        Q: Serialize + ?Sized + ToOwned<Owned = K>;

    fn remove<Q>(&self, key: &Q) -> Result<(), EmbeddedStoreError>
    where
        K: Borrow<Q>,
        Q: Serialize + ?Sized + ToOwned<Owned = K>;

    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn contain<Q>(&self, key: &Q) -> Result<bool, EmbeddedStoreError>
    where
        K: Borrow<Q>,
        Q: Serialize + ?Sized + ToOwned<Owned = K>;

    fn iter(&self) -> Self::Iterator<'_>;
}
