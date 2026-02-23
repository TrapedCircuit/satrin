use std::sync::Arc;

use quick_cache::sync::Cache;

use crate::{
    Store,
    map::Map,
    provider::wallet::{WalletRedisClient, user::Network},
    rocksdb::{RocksDB, map::RocksDBMap},
};

#[derive(Clone)]
pub struct WalletUserCache {
    redis: WalletRedisClient,
    cache: Arc<Cache<String, bool>>,
    store: RocksDBMap<String, bool>,
}

impl WalletUserCache {
    pub async fn new(redis_url: &str, store_path: Option<impl AsRef<str>>) -> anyhow::Result<Self> {
        let redis = WalletRedisClient::new(redis_url).await?;
        let store: RocksDBMap<String, bool> = if let Some(store_path) = store_path {
            RocksDB::open_map(store_path)
        } else {
            RocksDB::open_map("wallet_user_cache")
        };
        let cache: Arc<Cache<String, bool>> = Arc::new(Cache::new(2_000_000));

        let mut count = 0usize;
        for (key, exists) in store.iter() {
            cache.insert(key.to_string(), *exists);
            if *exists {
                count += 1;
            }
        }

        tracing::info!("Wallet user cache initialized with {} users", count);

        Ok(Self { redis, cache, store })
    }

    pub async fn exists_user(&self, user: &str) -> bool {
        if let Some(exists) = self.cache.get(user) {
            return exists;
        }

        match self.redis_exists(user).await {
            Ok(exists) => exists,
            Err(e) => {
                tracing::error!("Wallet redis client error: {}", e);
                false
            }
        }
    }

    pub fn cache(&self) -> &Arc<Cache<String, bool>> {
        &self.cache
    }

    pub fn store(&self) -> &RocksDBMap<String, bool> {
        &self.store
    }

    async fn redis_exists(&self, key: &str) -> anyhow::Result<bool> {
        let exists = self.redis.exists(Network::Ethereum, key).await? ||
            self.redis.exists_vault(Network::Ethereum, key).await? ||
            self.redis.exists_sub_acount(Network::Ethereum, key).await?;

        self.cache.insert(key.to_owned(), exists);
        self.store.insert(key.to_owned(), exists)?;

        Ok(exists)
    }

    pub async fn set_user_vault(&self, user: &str, vault: &str) -> anyhow::Result<()> {
        self.redis.set_user_vaults(Network::Ethereum, user, &[vault.to_owned()]).await?;
        self.cache.insert(vault.to_owned(), true);
        self.store.insert(vault.to_owned(), true)?;
        Ok(())
    }

    pub async fn set_user_sub_accounts(
        &self,
        user: &str,
        sub_accounts: &[String],
    ) -> anyhow::Result<()> {
        self.redis.set_user_sub_accounts(Network::Ethereum, user, sub_accounts).await?;
        for sub_account in sub_accounts {
            self.cache.insert(sub_account.to_owned(), true);
            self.store.insert(sub_account.to_owned(), true)?;
        }
        Ok(())
    }

    pub async fn check_sub_account(&self, user: &str, sub_account: &str) -> anyhow::Result<bool> {
        let ok = self.redis.exists(Network::Ethereum, user).await? &&
            self.redis.exists_sub_acount(Network::Ethereum, sub_account).await?;
        Ok(ok)
    }
}
