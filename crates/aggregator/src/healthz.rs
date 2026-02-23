use axum::{
    Json,
    http::StatusCode,
    routing::{Router, get},
};
use serde::Serialize;
use tokio::{net::TcpListener, task::JoinHandle};

use crate::utils::{get_clickhouse, get_kafka_producer, get_postgres, get_redis};

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: String,
    timestamp: i64,
    services: ServicesHealth,
}

#[derive(Debug, Serialize)]
struct ServicesHealth {
    postgres: ServiceStatus,
    clickhouse: ServiceStatus,
    redis: ServiceStatus,
    kafka: ServiceStatus,
}

#[derive(Debug, Serialize)]
struct ServiceStatus {
    status: String,
    message: String,
    latency_ms: Option<u64>,
}

async fn health_check() -> (StatusCode, Json<HealthResponse>) {
    let postgres_status = check_postgres().await;
    let clickhouse_status = check_clickhouse().await;
    let redis_status = check_redis().await;
    let kafka_status = check_kafka().await;

    let overall_status = if postgres_status.status == "healthy" &&
        clickhouse_status.status == "healthy" &&
        redis_status.status == "healthy" &&
        kafka_status.status == "healthy"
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
            clickhouse: clickhouse_status,
            redis: redis_status,
            kafka: kafka_status,
        },
    };

    let status_code =
        if overall_status == "healthy" { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };

    (status_code, Json(response))
}

async fn check_postgres() -> ServiceStatus {
    let start = std::time::Instant::now();
    let db = get_postgres().await;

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

async fn check_clickhouse() -> ServiceStatus {
    let start = std::time::Instant::now();
    let ch = get_clickhouse().await;

    match ch.query("SELECT 1").execute().await {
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

async fn check_redis() -> ServiceStatus {
    let start = std::time::Instant::now();
    let redis = get_redis().await;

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

async fn check_kafka() -> ServiceStatus {
    let start = std::time::Instant::now();
    let kafka = get_kafka_producer();

    match kafka.list_topics().await {
        Ok(_) => {
            let latency = start.elapsed().as_millis() as u64;
            ServiceStatus {
                status: "healthy".to_string(),
                message: "Kafka connection successful".to_string(),
                latency_ms: Some(latency),
            }
        }
        Err(e) => ServiceStatus {
            status: "unhealthy".to_string(),
            message: format!("Kafka connection failed: {}", e),
            latency_ms: None,
        },
    }
}

pub fn spawn_server(port: u16, router_path: &'static str) -> JoinHandle<()> {
    tokio::spawn(async move {
        let app = Router::new().route(router_path, get(health_check));
        let listener = TcpListener::bind(format!("0.0.0.0:{}", port)).await.unwrap();

        tracing::info!("Aggregator healthz server starting on port {}", port);

        match axum::serve(listener, app).await {
            Ok(_) => {}
            Err(e) => tracing::error!("Server error: {}", e),
        }
    })
}
