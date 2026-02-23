# satrin-aggregator

## Overview

`satrin-aggregator` is a data aggregation service that reads raw time-series data from ClickHouse, computes windowed statistics across multiple timeframes, and persists the results to PostgreSQL. It also consumes user activity events from Kafka and stores them in ClickHouse.

## Architecture

```
satrin-aggregator/
└── src/
    ├── main.rs                    # Entry point — orchestrates all tasks
    ├── config.rs                  # Configuration singleton (env vars)
    ├── healthz.rs                 # HTTP health check server (/hz)
    ├── utils.rs                   # Singleton clients (PG, CH, Redis, Kafka, CMC)
    ├── aggregator/
    │   ├── mod.rs                 # Module root
    │   ├── statistic.rs           # SpotStatisticAggregator
    │   └── perp_statistic.rs      # PerpStatisticAggregator
    └── consumer/
        ├── mod.rs                 # Module root
        └── user_activity.rs       # UserActivityConsumer (Kafka → ClickHouse)
```

## Startup Flow (`main.rs`)

1. Load env vars via `dotenv` → init tracing
2. Initialize singleton clients: PostgreSQL, ClickHouse, Kafka, Redis
3. Spawn health check HTTP server (configurable port)
4. Start all tasks concurrently via `tokio::select!`:
   - `SpotStatisticAggregator::run()` (30s delay to let indexer populate data)
   - `PerpStatisticAggregator::run()`
   - `UserActivityConsumer::run()`

## Data Pipeline

```
ClickHouse (raw time-series data)
    │
    ├─ SpotStatisticAggregator
    │   ├─ get_recent_pool_trade_ids()
    │   ├─ get_recent_token_trade_ids()
    │   ├─ For each timeframe (M15, M30, H1, H4, D1, D7):
    │   │   ├─ get_pool_trade_statistics_by_ids()
    │   │   ├─ get_token_trade_statistics_by_ids()
    │   │   ├─ get_recent_pool_state_statistics()
    │   │   └─ get_recent_token_state_statistics()
    │   └─ Upsert windowed statistics → PostgreSQL
    │
    ├─ PerpStatisticAggregator
    │   ├─ get_recent_perp_trade_ids()
    │   ├─ get_recent_perp_asset_trade_ids()
    │   ├─ get_recent_perp_asset_position_ids()
    │   ├─ For each timeframe (M15, M30, H1, H4, D1, D7):
    │   │   ├─ get_perp_trade_statistics_by_ids()
    │   │   ├─ get_recent_perp_state_statistics()
    │   │   ├─ get_recent_perp_position_statistics()
    │   │   ├─ get_perp_asset_trade_statistics_by_ids()
    │   │   ├─ get_recent_perp_asset_state_statistics()
    │   │   └─ get_recent_perp_asset_position_statistics()
    │   └─ Upsert windowed statistics → PostgreSQL
    │
    └─ Kafka (UserActivity topic)
        └─ UserActivityConsumer
            ├─ Buffers events (capacity: 1024)
            ├─ Flush every 1 second
            └─ insert_user_activities() → ClickHouse
```

## Module: `aggregator/` — Statistic Aggregation

### SpotStatisticAggregator (`statistic.rs`)

- **Purpose**: Aggregates spot trading statistics from ClickHouse and writes windowed results to PostgreSQL.
- **Timeframes**: M15, M30, H1, H4, D1, D7.
- **Initialization**: On first run, aggregates from 7 days ago to catch up.
- **Loop interval**: Every 1 second.
- **Statistics produced**:
  - Windowed pool trade statistics (volume, trade count by timeframe)
  - Windowed pool state statistics (price, liquidity snapshots)
  - Windowed token trade statistics
  - Windowed token state statistics

### PerpStatisticAggregator (`perp_statistic.rs`)

- **Purpose**: Aggregates perpetual futures statistics from ClickHouse and writes windowed results to PostgreSQL.
- **Timeframes**: M15, M30, H1, H4, D1, D7.
- **Initialization**: Same 7-day catch-up as spot.
- **Loop interval**: Every 1 second.
- **Statistics produced**:
  - Windowed perp trade statistics
  - Windowed perp state statistics (OI, funding, mark price)
  - Windowed perp position statistics
  - Windowed perp asset trade statistics
  - Windowed perp asset state statistics
  - Windowed perp asset position statistics

## Module: `consumer/` — Kafka Consumers

### UserActivityConsumer (`user_activity.rs`)

- **Purpose**: Consumes `RawUserActivityEvent` messages from Kafka and batch-inserts into ClickHouse.
- **Buffer capacity**: 1024 events.
- **Flush interval**: Every 1 second.
- **Kafka group**: Uses `KAFKA_GROUP_ID` from config.

## Health Check (`healthz.rs`)

- **Endpoint**: `GET /hz`
- **Response**: JSON with per-service health status.
- **Services checked**: PostgreSQL, ClickHouse, Redis, Kafka.
- **Structs**: `HealthResponse`, `ServicesHealth`, `ServiceStatus`.

## Configuration (`config.rs`)

Loaded from environment variables via `OnceLock` singleton:

| Env Variable | Description | Default |
|---|---|---|
| `PORT` | Health check server port | — |
| `CLICKHOUSE_URL` | ClickHouse server URL | — |
| `CLICKHOUSE_USER` | ClickHouse username | — |
| `CLICKHOUSE_PASSWORD` | ClickHouse password | — |
| `CLICKHOUSE_DATABASE` | ClickHouse database name | — |
| `PG_URL` | PostgreSQL connection URL | — |
| `MAX_DB_CONNECTIONS` | Max PG pool connections | `300` |
| `REDIS_URL` | Redis connection URL | — |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka bootstrap servers | — |
| `KAFKA_API_KEY` | Kafka SASL API key | — |
| `KAFKA_API_SECRET` | Kafka SASL API secret | — |
| `KAFKA_GROUP_ID` | Kafka consumer group ID | — |

## Dependencies on `satrin-core`

```toml
features = ["datahub", "hyperliquid"]
```

### Used Components

- **DataHub**: `PostgresClient`, `ClickHouseClient`, `RedisClient`, `KafkaProducer`.
- **Schema**: `RawUserActivityEvent`, `Timeframe`.
- **Types**: `Timeframe` (M15, M30, H1, H4, D1, D7).
- **Providers**: `CoinMarketCapProvider` (initialized but mainly used by other services).
- **Utilities**: `setup_tracing()`.

## Patterns and Conventions

- **Singleton Clients** — `OnceCell` / `OnceLock` for thread-safe lazy initialization.
- **Windowed Statistics** — Each aggregation produces a `Windowed<K, S>` result containing current and previous time-window snapshots for comparison (e.g., 24h change).
- **Catch-up on Startup** — Aggregators replay the last 7 days of data on first run to populate statistics tables.
- **1-Second Aggregation Loop** — Both spot and perp aggregators run every 1 second for near-real-time statistics.
- **Buffered Kafka Consumption** — User activity events are buffered (1024 capacity) and batch-flushed every 1 second.
- **Error Handling** — `anyhow::Result` with `tracing` logging. Errors in individual timeframe aggregation do not crash the loop.
