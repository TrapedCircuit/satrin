use crate::datahub::{
    clickhouse::lock::ClickhouseLock,
    error::{DataProviderError, Result},
};
use std::time::Duration;

use super::ClickHouseClient;

/// Represents a single migration file
#[derive(Debug, Clone)]
pub struct Migration {
    pub version: i64,
    pub name: String,
    pub sql: String,
}

impl From<sqlx::migrate::Migration> for Migration {
    fn from(migration: sqlx::migrate::Migration) -> Self {
        Self {
            version: migration.version,
            name: migration.description.to_string(),
            sql: migration.sql.to_string(),
        }
    }
}

/// Migration runner for ClickHouse
pub struct Migrator {
    client: ClickHouseClient,
    migrations: Vec<Migration>,
}

impl Migrator {
    pub fn new(client: &ClickHouseClient, migrations: Vec<Migration>) -> Self {
        Self { client: client.clone(), migrations }
    }

    /// Initialize the migrations table to track applied migrations
    async fn init_migrations_table(&self) -> Result<()> {
        let sql = r#"
            CREATE TABLE IF NOT EXISTS _clickhouse_migrations (
                version Int64,
                name String,
                applied_at DateTime64(3) DEFAULT now64(3),
                checksum String
            ) ENGINE = ReplacingMergeTree()
            ORDER BY version
        "#;

        self.client.client.query(sql).execute().await?;
        tracing::info!("Initialized migrations table");
        Ok(())
    }

    /// Get list of applied migrations
    async fn get_applied_migrations(&self) -> Result<Vec<i64>> {
        #[derive(Debug, clickhouse::Row, serde::Deserialize)]
        struct AppliedMigration {
            version: i64,
        }

        let query = "SELECT version FROM _clickhouse_migrations ORDER BY version";
        let applied: Vec<AppliedMigration> = self.client.client.query(query).fetch_all().await?;

        Ok(applied.into_iter().map(|m| m.version).collect())
    }

    /// Calculate checksum for a migration SQL
    fn calculate_checksum(sql: &str) -> String {
        use std::{
            collections::hash_map::DefaultHasher,
            hash::{Hash, Hasher},
        };

        let mut hasher = DefaultHasher::new();
        sql.hash(&mut hasher);
        format!("{:x}", hasher.finish())
    }

    /// Split SQL into individual statements, removing comments
    fn split_sql_statements(sql: &str) -> Vec<String> {
        sql.split(';')
            .map(|statement| {
                // Remove comment lines from each statement
                statement
                    .lines()
                    .filter(|line| {
                        let trimmed = line.trim();
                        !trimmed.is_empty() && !trimmed.starts_with("--")
                    })
                    .collect::<Vec<&str>>()
                    .join("\n")
            })
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty() && !s.chars().all(|c| c.is_whitespace()))
            .collect()
    }

    /// Record a migration as applied
    async fn record_migration(&self, migration: &Migration) -> Result<()> {
        let checksum = Self::calculate_checksum(&migration.sql);

        let query = format!(
            "INSERT INTO _clickhouse_migrations (version, name, checksum) VALUES ({}, '{}', '{}')",
            migration.version,
            migration.name.replace("'", "''"), // Escape single quotes
            checksum
        );

        self.client.client.query(&query).execute().await?;

        Ok(())
    }

    /// Execute a single migration
    async fn execute_migration(&self, migration: &Migration) -> Result<()> {
        tracing::debug!("Applying migration {}: {}", migration.version, migration.name);

        // Split SQL into individual statements
        let statements = Self::split_sql_statements(&migration.sql);

        if statements.is_empty() {
            tracing::warn!("Migration {} has no SQL statements to execute", migration.version);
            return Ok(());
        }

        tracing::debug!("Executing {} statement(s)", statements.len());

        // Execute all statements
        for (idx, statement) in statements.iter().enumerate() {
            let stmt_preview = if statement.len() > 100 { &statement[..100] } else { statement };

            tracing::debug!("Statement {} of {}: {}", idx + 1, statements.len(), stmt_preview);

            self.client.client.query(statement).execute().await.map_err(|e| {
                tracing::error!(
                    "Failed to execute migration {} statement {}: {}\nSQL: {}",
                    migration.version,
                    idx + 1,
                    e,
                    statement
                );
                e
            })?;

            tracing::debug!("✓ Statement {} executed", idx + 1);

            // For ALTER operations on ClickHouse Cloud, wait for metadata to sync
            if statement.trim().to_uppercase().starts_with("ALTER") {
                tracing::info!("⏳ Waiting 5s for ALTER to sync...");
                tokio::time::sleep(Duration::from_millis(5000)).await;
            }
            // For DROP/CREATE operations, also wait a bit
            else if statement.trim().to_uppercase().starts_with("DROP") ||
                statement.trim().to_uppercase().starts_with("CREATE")
            {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }

        // Only record the migration after successful execution
        self.record_migration(migration).await?;

        tracing::debug!("✓ Successfully applied migration {}", migration.version);

        Ok(())
    }

    /// Run all pending migrations
    pub async fn run(&self) -> Result<()> {
        // Acquire distributed lock to ensure only one process runs migrations
        let lock = ClickhouseLock::new("clickhouse_migrations", self.client.client.clone());

        tracing::info!("Acquiring migration lock...");

        // Try to acquire lock with timeout
        let handle =
            tokio::time::timeout(Duration::from_secs(300), lock.lock()).await.map_err(|_| {
                DataProviderError::AnyhowError(anyhow::anyhow!(
                    "Timeout waiting for migration lock"
                ))
            })??;

        tracing::info!("✓ Migration lock acquired");

        // Execute migrations and capture result
        let result = async {
            // Initialize migrations table if it doesn't exist
            self.init_migrations_table().await?;

            // Get applied migrations
            let applied = self.get_applied_migrations().await?;
            tracing::info!("Found {} applied migrations", applied.len());

            // Load migration files
            let migrations = self.migrations.clone();
            tracing::info!("Found {} migration files", migrations.len());

            // Filter pending migrations
            let pending: Vec<_> =
                migrations.into_iter().filter(|m| !applied.contains(&m.version)).collect();

            if pending.is_empty() {
                tracing::info!("No pending migrations to apply");
                return Ok(());
            }

            tracing::info!("Applying {} pending migrations", pending.len());

            // Execute pending migrations
            for migration in pending {
                self.execute_migration(&migration).await?;
                tracing::info!("✓ Migration {} applied successfully", migration.name);
            }

            tracing::info!("✓ All migrations applied successfully");

            Ok(())
        }
        .await;

        // Always release lock, regardless of success or failure
        match handle.unlock().await {
            Ok(_) => tracing::info!("✓ Migration lock released"),
            Err(e) => tracing::error!("Failed to release migration lock: {}", e),
        }

        // Return the migration result
        result
    }

    /// Get migration status (applied and pending)
    pub async fn status(&self) -> Result<MigrationStatus> {
        self.init_migrations_table().await?;

        let applied = self.get_applied_migrations().await?;
        let all_migrations = self.migrations.clone();
        let pending: Vec<_> =
            all_migrations.iter().filter(|m| !applied.contains(&m.version)).cloned().collect();

        let applied_migrations: Vec<_> =
            all_migrations.into_iter().filter(|m| applied.contains(&m.version)).collect();

        Ok(MigrationStatus { applied: applied_migrations, pending })
    }
}

/// Migration status information
#[derive(Debug)]
pub struct MigrationStatus {
    pub applied: Vec<Migration>,
    pub pending: Vec<Migration>,
}

impl ClickHouseClient {
    pub fn migrator(&self) -> Migrator {
        let migrator = sqlx::migrate!("./migrations/clickhouse");
        let migrations = migrator.migrations.iter().map(|m| Migration::from(m.clone())).collect();
        Migrator::new(self, migrations)
    }
}
