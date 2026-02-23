use serde::{Deserialize, Serialize};
use std::time::Instant;

use crate::models::Resourcer;

#[derive(Debug, Serialize, Deserialize)]
pub struct HealthStatus {
    pub status: String,
    pub postgres_status: DatabaseStatus,
    pub timestamp: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DatabaseStatus {
    pub available: bool,
    pub response_time_ms: Option<u64>,
    pub error: Option<String>,
}

impl Resourcer {
    pub async fn health_check(&self) -> HealthStatus {
        // Check PostgreSQL
        tracing::info!("Start Checking PostgreSQL health");
        let postgres_status = self.check_postgres_health().await;
        tracing::info!("End Checking PostgreSQL health {:?}", postgres_status);

        HealthStatus {
            status: "ok".to_string(),
            postgres_status,
            timestamp: chrono::Utc::now().timestamp() as u64,
        }
    }

    async fn check_postgres_health(&self) -> DatabaseStatus {
        let start_time = Instant::now();

        let read_res = sqlx::query("SELECT 1").fetch_optional(&self.db.pool).await;
        let write_res = sqlx::query("SELECT 1").fetch_optional(&self.db.pool).await;

        match (read_res, write_res) {
            (Ok(_), Ok(_)) => DatabaseStatus {
                available: true,
                response_time_ms: Some(start_time.elapsed().as_millis() as u64),
                error: None,
            },
            (r, w) => {
                let mut errors = vec![];
                if let Err(e) = r {
                    errors.push(format!("read: {}", e));
                }
                if let Err(e) = w {
                    errors.push(format!("write: {}", e));
                }
                DatabaseStatus {
                    available: false,
                    response_time_ms: None,
                    error: Some(errors.join("; ")),
                }
            }
        }
    }
}
