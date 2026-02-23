# satrin-server

## Overview

`satrin-server` provides the client-facing API layer for satrin. It ships as two separate binaries:

- **`api`** — REST API server for querying market data, statistics, order books, candles, and more.
- **`websocket`** — WebSocket server for real-time market data subscriptions (order books, trades, notifications).

Both binaries share a common library (`src/lib.rs`) with shared modules.

## Architecture

```
satrin-server/
├── bin/
│   ├── api.rs                 # REST API binary entry point
│   └── websocket.rs           # WebSocket binary entry point
├── examples/
│   └── ws_client.rs           # WebSocket client example
└── src/
    ├── lib.rs                 # Library root
    ├── config.rs              # ApiConfig + WsConfig singletons
    ├── lighter.rs             # Lighter-specific API types
    ├── models/
    │   ├── mod.rs             # Resourcer (wraps DB clients)
    │   └── health.rs          # Health check models
    ├── api/
    │   ├── mod.rs             # API server setup, middleware, CORS
    │   ├── middleware.rs       # (placeholder)
    │   ├── types/
    │   │   ├── mod.rs
    │   │   ├── error.rs       # AppError enum
    │   │   ├── pagination.rs  # PaginationMeta
    │   │   └── response.rs    # ApiResponse, CacheControl
    │   └── v1/
    │       ├── mod.rs         # Route definitions
    │       ├── market.rs      # /perps, /spots list endpoints
    │       ├── perp.rs        # Perp detail endpoints
    │       ├── spot.rs        # Spot detail endpoints
    │       ├── books.rs       # Order book endpoints
    │       ├── candles.rs     # OHLCV candle endpoints
    │       ├── holders.rs     # Position holders endpoint
    │       ├── liquidation.rs # Liquidation data endpoint
    │       └── leaderboard.rs # (commented out)
    └── websocket/
        ├── mod.rs
        ├── server.rs          # WebSocket server + upgrade handler
        ├── core/
        │   ├── mod.rs         # WebSocketCore — connection lifecycle
        │   ├── router.rs      # Subscription router (DashMap-based)
        │   ├── auth.rs        # (placeholder)
        │   └── rate_limit.rs  # (placeholder)
        ├── downstream/
        │   ├── mod.rs         # DownStreams orchestrator + DownStream trait
        │   ├── redis.rs       # Redis downstream (l2book, bookdiff)
        │   └── kafka.rs       # Kafka downstream (user_notifications)
        └── types/
            ├── mod.rs
            ├── ws.rs          # WsIn / WsOut message enums
            ├── subscription.rs # Subscription enum
            ├── connection.rs  # ConnectionId, Connection
            ├── errors.rs      # WsError enum
            └── books.rs       # WsBook, WsBookDiff
```

## Binary: `api` (`bin/api.rs`)

### Startup Flow

1. Load env vars → init tracing
2. Initialize: PostgreSQL, ClickHouse, Redis clients
3. Create `Resourcer` (wraps all DB clients)
4. Spawn REST API server on configured port

### REST API Routes (`api/v1/mod.rs`)

All routes are under `/api/v1/`:

| Method | Path | Handler | Description |
|--------|------|---------|-------------|
| GET | `/health` | `health()` | Health check (PG, CH, Redis) |
| GET | `/perps` | `get_perps()` | List perp assets with filtering/sorting |
| GET | `/perps/asset/{network}/{asset_id}` | `get_perp_asset_detail()` | Single perp asset detail |
| GET | `/perps/asset/{network}/{asset_id}/markets` | `get_perp_list_by_asset_id()` | All perps for an asset |
| GET | `/perps/{exchange}/{perp_id}/info` | `get_perp_info()` | Perp market statistics |
| GET | `/perps/{exchange}/{perp_id}/books` | `get_perp_books()` | Order book snapshot |
| GET | `/perps/{exchange}/{perp_id}/candles` | `get_perp_candles()` | OHLCV candlestick data |
| GET | `/perps/{exchange}/{perp_id}/liquidation` | `get_perp_liquidation()` | Liquidation data |
| GET | `/perps/{exchange}/{perp_id}/holders` | `get_perp_holders()` | Position holders with pagination |
| GET | `/spots` | `get_spots()` | List tokens with filtering/sorting |
| GET | `/spots/token/{network}/{token_id}` | `get_token_detail()` | Single token detail |
| GET | `/spots/token/{network}/{token_id}/markets` | `get_pool_list_by_token_id()` | All pools for a token |
| GET | `/spots/{exchange}/{pool_id}/info` | `get_pool_info()` | Pool statistics |
| GET | `/spots/{exchange}/{pair_id}/books` | `get_spot_books()` | Spot order book |
| GET | `/spots/{exchange}/{pair_id}/candles` | `get_spot_candles()` | Spot OHLCV candles |

### Query Parameters

**Market listings** (`/perps`, `/spots`):
- Filtering: volume, funding rate, OI, market cap, price change thresholds
- Sorting: various sort options (volume, price change, OI, etc.)
- Pagination: `limit`, `offset`

**Candles** (`/candles`):
- `tf` — Timeframe (e.g., 1m, 5m, 15m, 1h, 4h, 1d)
- `start_time`, `end_time` — Time range
- `limit` — Max number of candles

**Holders** (`/holders`):
- `limit`, `offset` — Pagination
- `sort_by` — ntl, entry_px, liq_px, funding, size
- `sort_desc` — Sort direction

### Middleware (`api/mod.rs`)

- **CORS** — `CorsLayer` allowing all origins/methods/headers.
- **Tracing** — `TraceLayer` for request/response logging.

### Response Types (`api/types/`)

- **`ApiResponse<T>`** — Standard envelope: `{ success, data, error, meta }`.
- **`AppError`** — Error enum: BadRequest, Unauthorized, NotFound, Internal, DataProvider, etc.
- **`PaginationMeta`** — `{ limit, offset, total, has_more }`.
- **`CacheControl`** / **`CachedResponse<T>`** — CDN cache headers (e.g., `no-cache` browser + `30s` CDN).

### Data Access

- **PostgreSQL** — Statistics queries via `Resourcer.db.query()`.
- **ClickHouse** — Candle/OHLCV queries with fallback to trade aggregation.
- **Redis** — Order book snapshots, liquidation data.

## Binary: `websocket` (`bin/websocket.rs`)

### Startup Flow

1. Load env vars → init tracing
2. Create `WebSocketCore` with downstream command channel
3. Spawn `DownStreams` (Redis + Kafka consumer tasks)
4. Run `ApiServer` (HTTP + WebSocket server)

### WebSocket Protocol (`websocket/types/ws.rs`)

**Client → Server (`WsIn`)**:
```json
{ "method": "subscribe", "subscription": { "type": "l2Book", "exchange": "...", "market_id": "..." } }
{ "method": "unsubscribe", "unsubscription": { "subscription_id": 123 } }
{ "method": "ping" }
```

**Server → Client (`WsOut`)**:
```json
{ "channel": "subscribed", "subscription_id": 123, "subscription_params": { ... } }
{ "channel": "unsubscribed", "subscription_id": 123 }
{ "channel": "l2Book", "data": { ... } }
{ "channel": "bookDiff", "data": { ... } }
{ "channel": "userNotification", "data": { ... } }
{ "channel": "error", "message": "..." }
{ "channel": "pong" }
```

### Subscription Types (`websocket/types/subscription.rs`)

| Type | Parameters | Source |
|------|-----------|--------|
| `Trades` | exchange, market_id | (planned) |
| `L2Book` | exchange, market_id, n_sig_figs, mantissa | Redis (500ms poll) |
| `BookDiff` | exchange, market_id, depth_percentage | Redis (3s poll) |
| `UserNotifications` | user_id | Kafka |

### Connection Management (`websocket/core/`)

- **`WebSocketCore`** — Manages WebSocket connection lifecycle. Handles message parsing, subscribe/unsubscribe, ping/pong, timeouts.
- **`Router`** — Subscription routing with `DashMap` for concurrent access:
  - `connections: DashMap<ConnectionId, Connection>`
  - `subscriptions: DashMap<SubscriptionId, (Subscription, ConnectionId)>`
  - `conn2subs: DashMap<ConnectionId, HashSet<SubscriptionId>>`
  - Methods: `subscribe()`, `unsubscribe()`, `send_to_subscription()`, `broadcast()`.

### Downstream System (`websocket/downstream/`)

- **`DownStream` trait** — Interface for data sources: `subscribe_types()`, `subscribe()`, `unsubscribe()`, `router()`.
- **`DownStreams`** — Orchestrates Redis + Kafka downstreams. Receives commands via channel, dispatches to appropriate downstream.

**Redis Downstream** (`redis.rs`):
- `l2book_handler()` — Polls Redis every 500ms, sends `WsBook` snapshots.
- `bookdiff_handler()` — Polls Redis every 3s, sends `WsBookDiff` updates.

**Kafka Downstream** (`kafka.rs`):
- `user_notifications` — Consumer for user notification events (setup exists).

## Configuration (`config.rs`)

### ApiConfig (for `api` binary)

| Env Variable | Description | Default |
|---|---|---|
| `PORT` | API server port | — |
| `REDIS_URL` | Redis connection URL | — |
| `CLICKHOUSE_URL` | ClickHouse URL | — |
| `CLICKHOUSE_USER` | ClickHouse username | — |
| `CLICKHOUSE_PASSWORD` | ClickHouse password | — |
| `CLICKHOUSE_DATABASE` | ClickHouse database | — |
| `PG_INDEXER_URL` | PostgreSQL connection URL | — |
| `PG_INDEXER_MAX_CONNECTIONS` | Max PG pool connections | `300` |

### WsConfig (for `websocket` binary)

| Env Variable | Description | Default |
|---|---|---|
| `PORT` | WebSocket server port | — |
| `REDIS_URL` | Redis connection URL | — |
| `API_SERVICE_URL` | REST API internal URL | — |
| `WS_TIMEOUT` | Connection timeout (seconds) | `120` |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka bootstrap servers | — |
| `KAFKA_GROUP_ID` | Kafka consumer group ID | — |
| `KAFKA_AUTO_OFFSET_RESET` | Offset reset strategy | — |

## Dependencies on `satrin-core`

```toml
features = ["datahub", "providers", "hyperliquid"]
```

### Used Components

- **DataHub**: `PostgresClient`, `ClickHouseClient`, `RedisClient`, `KafkaConsumer`.
- **Schema**: All statistics types, orderbook types, perp/pool/token schemas.
- **Types**: `Timeframe`, `Network`, `Exchange`, `Perp`, `Pool`.
- **Providers**: Hyperliquid `HttpClient` (for Lighter order book forwarding).
- **Utilities**: `setup_tracing()`.

## Patterns and Conventions

- **Two-Binary Design** — REST API and WebSocket are separate processes for independent scaling.
- **Resourcer Pattern** — `Resourcer` struct wraps all DB clients, passed as Axum state.
- **CDN Caching** — `CacheControl` headers: `no-cache` for browser + short TTL (30s) for CDN.
- **Subscription Router** — Lock-free concurrent routing via `DashMap`.
- **Downstream Abstraction** — `DownStream` trait decouples subscription sources from WebSocket core.
- **Error Handling** — `AppError` enum with HTTP status codes, error codes, user messages, and retryability flags.
