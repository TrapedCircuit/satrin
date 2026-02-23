use std::{thread::sleep, time::Duration};

use redis::{Client, Commands, TlsCertificates, aio::ConnectionManager};

use crate::datahub::error::{DataProviderError, Result};

pub mod parse;
mod value;
pub use value::RedisValue;

#[derive(Clone)]
pub struct RedisClient {
    mgr: ConnectionManager,
    url: String,
}

impl RedisClient {
    pub async fn new(url: &str) -> Result<Self> {
        // This can be called successfully at most once in any process execution.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        // URL format: redis://user:pass@host:port or rediss://user:pass@host:port (TLS)
        let client = if url.starts_with("rediss://") {
            Client::build_with_tls(url, TlsCertificates { client_tls: None, root_cert: None })?
        } else {
            Client::open(url)?
        };
        let mgr = ConnectionManager::new(client).await?;
        Ok(Self { mgr, url: url.to_string() })
    }

    pub(crate) fn get_connection(&self) -> ConnectionManager {
        self.mgr.clone()
    }

    pub async fn health_check(&self) -> Result<bool> {
        let mut conn = self.get_connection();
        let result: String = redis::cmd("PING").query_async(&mut conn).await?;
        Ok(result == "PONG")
    }

    /// Create a new distributed lock (does not acquire it)
    pub fn lock(&self, lock_key: &str, ttl_secs: u64) -> Result<DistributedLock> {
        let client = self.create_sync_client()?;
        Ok(DistributedLock::new(client, lock_key, ttl_secs))
    }

    /// Try to acquire a lock once, returns a guard that auto-releases on drop
    pub fn try_lock(&self, lock_key: &str, ttl_secs: u64) -> Result<DistributedLockGuard> {
        let client = self.create_sync_client()?;
        DistributedLockGuard::try_new(client, lock_key, ttl_secs)
    }

    /// Acquire a lock with retry, returns a guard that auto-releases on drop
    pub fn lock_with_retry(
        &self,
        lock_key: &str,
        ttl_secs: u64,
        retry_interval: Duration,
        max_wait: Duration,
    ) -> Result<DistributedLockGuard> {
        let client = self.create_sync_client()?;
        DistributedLockGuard::new_with_retry(client, lock_key, ttl_secs, retry_interval, max_wait)
    }

    /// Execute a closure while holding the lock
    pub fn with_lock<T, F>(&self, lock_key: &str, ttl_secs: u64, f: F) -> Result<Option<T>>
    where
        F: FnOnce() -> T,
    {
        let guard = self.try_lock(lock_key, ttl_secs)?;
        if guard.is_acquired() { Ok(Some(f())) } else { Ok(None) }
    }

    /// Execute a closure while holding the lock, with retry
    pub fn with_lock_retry<T, F>(
        &self,
        lock_key: &str,
        ttl_secs: u64,
        retry_interval: Duration,
        max_wait: Duration,
        f: F,
    ) -> Result<Option<T>>
    where
        F: FnOnce() -> T,
    {
        let guard = self.lock_with_retry(lock_key, ttl_secs, retry_interval, max_wait)?;
        if guard.is_acquired() { Ok(Some(f())) } else { Ok(None) }
    }

    fn create_sync_client(&self) -> Result<Client> {
        let url: &str = &self.url;
        let client = if url.starts_with("rediss://") {
            Client::build_with_tls(url, TlsCertificates { client_tls: None, root_cert: None })?
        } else {
            Client::open(url)?
        };
        Ok(client)
    }
}

/// Distributed lock implementation using Redis SET NX with expiration
pub struct DistributedLock {
    client: Client,
    key: String,
    value: String,
    ttl_secs: u64,
}

impl DistributedLock {
    pub fn new(client: Client, lock_key: &str, ttl_secs: u64) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let value = format!("{}:{}", std::process::id(), nanos);
        Self { client, key: format!("lock:{}", lock_key), value, ttl_secs }
    }

    /// Try to acquire the lock once
    pub fn try_acquire(&self) -> Result<bool> {
        let mut conn = self.client.get_connection().map_err(DataProviderError::RedisError)?;
        let result: redis::RedisResult<String> = redis::cmd("SET")
            .arg(&self.key)
            .arg(&self.value)
            .arg("NX")
            .arg("EX")
            .arg(self.ttl_secs)
            .query(&mut conn);

        Ok(matches!(result, Ok(ref s) if s == "OK"))
    }

    /// Acquire with retry until timeout
    pub fn acquire(&self, retry_interval: Duration, max_wait: Duration) -> Result<bool> {
        let start = std::time::Instant::now();
        loop {
            if self.try_acquire()? {
                return Ok(true);
            }
            if start.elapsed() >= max_wait {
                return Ok(false);
            }
            sleep(retry_interval);
        }
    }

    /// Release the lock (only if we own it)
    pub fn release(&self) -> Result<bool> {
        const SCRIPT: &str = r#"
            if redis.call("GET", KEYS[1]) == ARGV[1] then
                return redis.call("DEL", KEYS[1])
            else
                return 0
            end
        "#;
        let mut conn = self.client.get_connection().map_err(DataProviderError::RedisError)?;
        let result: i32 = redis::cmd("EVAL")
            .arg(SCRIPT)
            .arg(1)
            .arg(&self.key)
            .arg(&self.value)
            .query(&mut conn)
            .map_err(DataProviderError::RedisError)?;
        Ok(result == 1)
    }

    /// Extend the lock TTL (only if we own it)
    pub fn extend(&self, additional_secs: u64) -> Result<bool> {
        const SCRIPT: &str = r#"
            if redis.call("GET", KEYS[1]) == ARGV[1] then
                return redis.call("EXPIRE", KEYS[1], ARGV[2])
            else
                return 0
            end
        "#;
        let mut conn = self.client.get_connection().map_err(DataProviderError::RedisError)?;
        let result: i32 = redis::cmd("EVAL")
            .arg(SCRIPT)
            .arg(1)
            .arg(&self.key)
            .arg(&self.value)
            .arg((self.ttl_secs + additional_secs).to_string())
            .query(&mut conn)
            .map_err(DataProviderError::RedisError)?;
        Ok(result == 1)
    }

    /// Check if the lock is still held by us
    pub fn is_held(&self) -> Result<bool> {
        let mut conn = self.client.get_connection().map_err(DataProviderError::RedisError)?;
        let val: Option<String> = conn.get(&self.key).map_err(DataProviderError::RedisError)?;
        Ok(val.as_ref() == Some(&self.value))
    }
}

/// RAII guard that automatically releases the lock on drop
pub struct DistributedLockGuard {
    lock: DistributedLock,
    acquired: bool,
}

impl DistributedLockGuard {
    pub fn try_new(client: Client, lock_key: &str, ttl_secs: u64) -> Result<Self> {
        let lock = DistributedLock::new(client, lock_key, ttl_secs);
        let acquired = lock.try_acquire()?;
        Ok(Self { lock, acquired })
    }

    pub fn new_with_retry(
        client: Client,
        lock_key: &str,
        ttl_secs: u64,
        retry_interval: Duration,
        max_wait: Duration,
    ) -> Result<Self> {
        let lock = DistributedLock::new(client, lock_key, ttl_secs);
        let acquired = lock.acquire(retry_interval, max_wait)?;
        Ok(Self { lock, acquired })
    }

    #[inline]
    pub fn is_acquired(&self) -> bool {
        self.acquired
    }

    pub fn extend(&self, additional_secs: u64) -> Result<bool> {
        if self.acquired { self.lock.extend(additional_secs) } else { Ok(false) }
    }

    pub fn is_held(&self) -> Result<bool> {
        if self.acquired { self.lock.is_held() } else { Ok(false) }
    }
}

impl Drop for DistributedLockGuard {
    fn drop(&mut self) {
        if self.acquired &&
            let Err(e) = self.lock.release()
        {
            tracing::error!("Failed to release distributed lock: {}", e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_health_check() {
        let redis = RedisClient::new("redis://localhost:6379").await.unwrap();
        assert!(redis.health_check().await.unwrap());
    }
}
