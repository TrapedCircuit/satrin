use crate::datahub::error::Result;
use std::time::Duration;

#[derive(Clone)]
pub struct ClickhouseLock {
    name: String,
    client: clickhouse::Client,
}

/// A handle, that when dropped, attempts to unlock the owning lock.
pub struct ClickhouseLockHandle<'a> {
    lock: Option<&'a ClickhouseLock>,
}

impl ClickhouseLock {
    pub fn new(name: &str, client: clickhouse::Client) -> Self {
        Self { name: name.to_string(), client }
    }
    /// Attempts to lock this table a single time.
    pub async fn try_lock(&self) -> Result<Option<ClickhouseLockHandle<'_>>> {
        let query = format!("CREATE TABLE _lock_{} (i Int64)ENGINE=Null", self.name);

        match self.client.query(&query).execute().await {
            Ok(()) => (),
            Err(e) => {
                let error = e.to_string();
                // Check for various "table already exists" error messages
                if error.contains("already exists") ||
                    error.contains("ALREADY_EXISTS") ||
                    error.contains("TABLE_ALREADY_EXISTS")
                {
                    return Ok(None);
                } else {
                    return Err(e.into());
                }
            }
        }

        Ok(Some(ClickhouseLockHandle { lock: Some(self) }))
    }

    /// Attempts to lock this table.
    pub async fn lock(&self) -> Result<ClickhouseLockHandle<'_>> {
        let query = format!("CREATE TABLE _lock_{} (i Int64)ENGINE=Null", self.name);

        loop {
            match self.client.query(&query).execute().await {
                Ok(()) => break,
                Err(e) => {
                    let error = e.to_string();
                    // Check for various "table already exists" error messages
                    if error.contains("already exists") ||
                        error.contains("ALREADY_EXISTS") ||
                        error.contains("TABLE_ALREADY_EXISTS")
                    {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    } else {
                        return Err(e.into());
                    }
                }
            }
        }

        Ok(ClickhouseLockHandle { lock: Some(self) })
    }

    /// Resets this lock, forcefully unlocking it
    pub async fn reset(&self) -> Result<()> {
        self.client
            .query(&format!("DROP TABLE IF EXISTS _lock_{} SYNC", self.name))
            .execute()
            .await?;
        Ok(())
    }
}

impl ClickhouseLockHandle<'_> {
    /// Unlocks this handle (without spawning a tokio task)
    pub async fn unlock(mut self) -> Result<()> {
        self.lock.take().unwrap().reset().await
    }
}

impl Drop for ClickhouseLockHandle<'_> {
    fn drop(&mut self) {
        if let Some(lock) = self.lock.take().cloned() {
            tokio::spawn(async move {
                if let Err(e) = lock.reset().await {
                    tracing::error!("failed to reset lock: {}: {e:?}", lock.name);
                }
            });
        }
    }
}
