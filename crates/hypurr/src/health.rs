use anyhow::Result;
use axum::{Router, extract::State, http::StatusCode, response::Json, routing::get};
use satrin_core::datahub::{
    clickhouse::ClickHouseClient, postgres::PostgresClient, redis::RedisClient,
};
use serde::Serialize;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing;

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: String,
    timestamp: i64,
    services: ServicesHealth,
}

#[derive(Debug, Serialize)]
struct ServicesHealth {
    postgres: ServiceStatus,
    redis: ServiceStatus,
    clickhouse: ServiceStatus,
}

#[derive(Debug, Serialize)]
struct ServiceStatus {
    status: String,
    message: String,
    latency_ms: Option<u64>,
}

#[derive(Clone)]
struct HealthState {
    postgres: PostgresClient,
    redis: RedisClient,
    clickhouse: ClickHouseClient,
}

async fn health_check(State(state): State<Arc<HealthState>>) -> (StatusCode, Json<HealthResponse>) {
    // Check PostgreSQL
    let postgres_status = check_postgres(&state.postgres).await;

    // Check Redis
    let redis_status = check_redis(&state.redis).await;

    // Check ClickHouse
    let clickhouse_status = check_clickhouse(&state.clickhouse).await;

    let overall_status = if postgres_status.status == "healthy" &&
        redis_status.status == "healthy" &&
        clickhouse_status.status == "healthy"
    {
        "healthy"
    } else {
        "unhealthy"
    };

    let response = HealthResponse {
        status: overall_status.to_string(),
        timestamp: chrono::Utc::now().timestamp(),
        services: ServicesHealth {
            postgres: postgres_status,
            redis: redis_status,
            clickhouse: clickhouse_status,
        },
    };

    let status_code =
        if overall_status == "healthy" { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };

    (status_code, Json(response))
}

async fn check_postgres(db: &PostgresClient) -> ServiceStatus {
    let start = std::time::Instant::now();

    match db.health_check().await {
        Ok(_) => {
            let latency = start.elapsed().as_millis() as u64;
            ServiceStatus {
                status: "healthy".to_string(),
                message: "PostgreSQL connection successful".to_string(),
                latency_ms: Some(latency),
            }
        }
        Err(e) => ServiceStatus {
            status: "unhealthy".to_string(),
            message: format!("PostgreSQL connection failed: {}", e),
            latency_ms: None,
        },
    }
}

async fn check_redis(redis: &RedisClient) -> ServiceStatus {
    let start = std::time::Instant::now();
    match redis.health_check().await {
        Ok(true) => {
            let latency = start.elapsed().as_millis() as u64;
            ServiceStatus {
                status: "healthy".to_string(),
                message: "Redis ping successful".to_string(),
                latency_ms: Some(latency),
            }
        }
        Ok(false) => ServiceStatus {
            status: "unhealthy".to_string(),
            message: "Redis health check failed".to_string(),
            latency_ms: None,
        },
        Err(e) => ServiceStatus {
            status: "unhealthy".to_string(),
            message: format!("Redis health check failed: {}", e),
            latency_ms: None,
        },
    }
}

async fn check_clickhouse(ch: &ClickHouseClient) -> ServiceStatus {
    let start = std::time::Instant::now();

    match ch.health_check().await {
        Ok(_) => {
            let latency = start.elapsed().as_millis() as u64;
            ServiceStatus {
                status: "healthy".to_string(),
                message: "ClickHouse connection successful".to_string(),
                latency_ms: Some(latency),
            }
        }
        Err(e) => ServiceStatus {
            status: "unhealthy".to_string(),
            message: format!("ClickHouse connection failed: {}", e),
            latency_ms: None,
        },
    }
}

pub async fn start_health_server(
    postgres: PostgresClient,
    redis: RedisClient,
    clickhouse: ClickHouseClient,
    port: u16,
) -> Result<()> {
    let state = Arc::new(HealthState { postgres, redis, clickhouse });

    let app = Router::new().route("/ping", get(health_check)).with_state(state);

    let listener = TcpListener::bind(format!("0.0.0.0:{}", port)).await?;

    tracing::info!("Health check server starting on port {} (health: /ping)", port);

    axum::serve(listener, app).await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_health_check() {
        dotenv::dotenv().ok();
        satrin_core::tracing::setup_tracing();

        let state = Arc::new(HealthState {
            postgres: crate::utils::get_postgres().await.clone(),
            redis: crate::utils::get_redis().await.clone(),
            clickhouse: crate::utils::get_clickhouse().await.clone(),
        });

        let response = health_check(State(state)).await;
        assert_eq!(response.0, StatusCode::OK);
        assert!(response.1.status.contains("healthy"));
        tracing::info!("Health check response: {:?}", response);
    }
}
