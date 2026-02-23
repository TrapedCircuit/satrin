# satrin-core

## Overview

`satrin-core` is the foundational library crate for the entire satrin monorepo. It provides shared data models, database abstractions, blockchain provider clients, and embedded storage — used by all other crates (`satrin-indexer`, `satrin-aggregator`, `satrin-server`, `satrin-hypurr`).

## Architecture

```
satrin-core/
├── src/
│   ├── lib.rs              # Module root with feature-gated exports
│   ├── conv_utils.rs       # Conversion utilities
│   ├── tracing.rs          # Tracing/logging setup
│   ├── schema/             # Data models (always available)
│   ├── types/              # Trait definitions (always available)
│   ├── datahub/            # Database integrations (feature: datahub)
│   └── provider/           # External API clients (feature-gated)
└── migrations/
    ├── postgres/           # 20 PostgreSQL migration files
    └── clickhouse/         # 14 ClickHouse migration files
```

## Feature Flags

Feature flags control which modules and dependencies are compiled:

| Feature | Description | Key Dependencies |
|---------|-------------|------------------|
| `default` | `datahub` + `providers` | — |
| `full` | All features including embedded store | — |
| `datahub` | PostgreSQL, ClickHouse, Redis, Kafka | sqlx, clickhouse, rdkafka, redis |
| `embeded` | RocksDB embedded storage | rocksdb, sha2, bincode |
| `providers` | All provider clients | See individual providers |
| `solana` | Solana blockchain client | solana-sdk, solana-client |
| `hyperliquid` | Hyperliquid DEX client | alloy, reqwest, yawc |
| `hyperevm` | HyperEVM provider | alloy |
| `lighter` | Lighter DEX client | alloy, reqwest, yawc |
| `coinmarketcap` | CoinMarketCap API | cmc |
| `coingecko` | CoinGecko API | coingecko |
| `coinglass` | CoinGlass API | alloy, reqwest |
| `solscan` | Solscan API | reqwest |
| `clique-wallet` | Wallet cache integration | wallet-lib, quick_cache |

When modifying code, always be mindful of `#[cfg(feature = "...")]` guards — failing to add proper guards will cause compilation errors for downstream crates that only enable a subset of features.

## Module: `schema/` — Data Models

All `Raw*` structs serve as the canonical data representation throughout the system.

### Core Models

- **`RawToken`** (`schema/token.rs`) — Token metadata: network, token_id, name, symbol, decimals, supply, image_url, etc.
- **`RawTrade`** (`schema/trade.rs`) — Trade records: exchange, pool_id, price, size, volume, trader, side, fee, timestamp.
- **`RawPool`** (`schema/pool.rs`) — Trading pool/pair metadata: base/quote tokens, exchange, creator.
- **`RawVault`** (`schema/vault.rs`) — Vault metadata: leader, address, description, create_time.

### Perpetual Models (`schema/perps/`)

- **`RawPerp`** — Perp market metadata: sz_decimals, max_leverage, funding_interval.
- **`RawPerpAsset`** — Perp asset metadata with asset_class classification.
- **`RawPerpTrade`** — Extends `RawTrade` with leverage, direction, margin_mode.
- **`RawPerpPosition`** — Position data: size, leverage, entry/liq price, funding. Also has Redis-backed `PerpTopUserState`.

### Statistics Models (`schema/stats/`)

- **`TokenStatistic`** — Combines `TokenStateStatistic` + `TokenTradeStatistic`.
- **`PoolStatistic`** — Pool-level aggregated statistics.
- **`PerpStatistic`** — Perp market statistics.
- **`PerpAssetStatistic`** — Asset-level aggregated statistics.
- **`Windowed<K, S>`** — Container holding current + previous time-window snapshots.
- Wide table queries with pushdown optimization for efficient filtering/sorting.

### Other Models

- **`Candle`** (`schema/ohlcv.rs`) — OHLCV candlestick data with compact JSON field names.
- **`RawUserActivityEvent`** (`schema/user/activity.rs`) — User activity events for Kafka streaming.
- **Network/Exchange enums** (`schema/network.rs`) — Solana, HyperCore, HyperEvm, Lighter networks; 13+ exchange variants.
- **Orderbook types** (`schema/orderbook/`) — Level2 snapshots and book diffs.

## Module: `types/` — Traits and Abstractions

Domain traits that all data models implement:

- **`Network`** — Blockchain network identification (ID, name).
- **`Exchange`** — Exchange identification (ID, name).
- **`Token`** — Token data interface.
- **`Trade`** — Trade data interface.
- **`Pool`** — Pool/pair interface.
- **`Perp`** / **`PerpAsset`** / **`PerpTrade`** — Perpetual market interfaces.
- **`Position`** / **`Vault`** — Position and vault interfaces.
- **`Timeframe`** — Time window definitions (M15, M30, H1, H4, D1, D7).
- **`DedupeKey`** — Deduplication key extraction for statistics.
- **`CandleTimeframe`** — Maps timeframes to ClickHouse table names.

## Module: `datahub/` — Database Integrations

### PostgreSQL (`datahub/postgres.rs`)

- **`PostgresClient`** — Connection pool management with `sqlx::PgPool`.
- **`PgHandle`** — Generic executor (works with pool or transaction).
- **`PostgresTx`** — Transaction support.
- Migration system via `sqlx::migrate!` macro.
- Batch upserts with chunking (respects PG's 65535 parameter limit, ~3000-5000 rows per chunk).
- Wide table queries for statistics with JOIN optimization.

### ClickHouse (`datahub/clickhouse/`)

- **`ClickHouseClient`** — Client wrapper with custom migration system.
- **`Migrator`** — Tracks migrations in `_clickhouse_migrations` table with distributed locking.
- Decimal conversion utilities (`bigdecimal_to_ch_decimal128`, `ch_decimal128_to_bigdecimal`).
- Batch inserts with 100k chunk size.
- MaterializedViews for OHLCV data.
- ReplacingMergeTree for snapshot deduplication.

### Redis (`datahub/redis/`)

- **`RedisClient`** — Async connection manager with TLS support.
- **`DistributedLock`** / **`DistributedLockGuard`** — Redis-based distributed locking with TTL and RAII guard.
- Custom `RedisValue` types for deserialization.
- Used for: order book snapshots, perp top user positions, liquidity data.

### Kafka (`datahub/kafka/`)

- **`KafkaProducer`** — Async producer with batch support.
- **`KafkaConsumer`** / **`TypedConsumer`** / **`MultiConsumer`** — Type-safe consumer abstractions.
- **`KafkaConfig`** — Configuration with compression, SASL, and SSL support.
- **`KafkaMessage` trait** — Defines topic, partitions, replication factor per message type.
- Topics: `UserActivity`.

### Embedded Store (`datahub/store/`)

- **`Store` trait** — Abstract storage backend.
- **`RocksDB`** — Persistent embedded database with LZ4 compression, prefix extraction.
- **`MemoryDB`** — In-memory implementation for testing.
- **`Map<K, V>` trait** — Key-value storage interface.
- **`Singleton<T>` trait** — Single-value storage interface.
- Uses SHA256 for key prefixing and bincode for serialization.

## Module: `provider/` — External API Clients

### Hyperliquid (`provider/hyperliquid/`)

- **`HttpClient`** — HTTP client for info/explorer/exchange endpoints.
- **`WsClient`** — WebSocket client with pub/sub support.
- **`HLRequest` trait** — Typed request system (perps metadata, spot metadata, all mids, etc.).
- **`HLSubscription` trait** — Typed subscription system (asset contexts, trades).
- Supports mainnet and testnet.

### HyperEVM (`provider/hyperevm/`)

- **`HyperEvmProvider`** — EVM provider wrapper using Alloy.
- **`Erc20Ops`** — ERC20 token operations.
- **`HyperswapOps`** — HyperSwap V3 pool operations.
- **`HyperbeatOps`** — ERC4626 vault operations (deposit, redemption, data feed).
- Block queries with retry logic.

### Lighter (`provider/lighter/`)

- **`HttpClient`** — HTTP API for order book, funding rates.
- **`WsClient`** — WebSocket for market stats subscriptions.

### Third-Party APIs (`provider/thirdparty/`)

- **CoinMarketCap** — Token search and metadata retrieval with rate limiting.
- **CoinGecko** — Token search, info, and price data.
- **CoinGlass** — Position data and funding rates for Hyperliquid.
- **Solscan** — Solana token transfers and holder info.

### Wallet (`provider/wallet/`)

- **`WalletRedisClient`** — Redis-based wallet cache.
- **`WalletUserCache`** — User account caching with `quick_cache`.

## Error Types

- **`DataProviderError`** (`datahub/error.rs`) — Unified error for all datahub operations (ClickHouse, Postgres, Redis, Kafka, JSON, Anyhow).
- **`EmbeddedStoreError`** (`datahub/store/error.rs`) — Bincode and RocksDB errors.
- **`KafkaError`** (`datahub/kafka/error.rs`) — Client, send, and topic errors.
- **`Transport::Error`** (`provider/transport.rs`) — Connection, request, response, timeout errors.

## Migration System

- **PostgreSQL**: Uses `sqlx::migrate!` macro pointing to `migrations/postgres/`.
- **ClickHouse**: Custom migration system in `datahub/clickhouse/migrate.rs` with distributed locking via `datahub/clickhouse/lock.rs`.

## Conventions

- All data models use `serde` derive macros with `snake_case` field naming.
- Batch operations chunk data to respect database parameter limits.
- Feature flags must be correctly applied to all conditional code paths.
- Provider clients use retry logic via `backon` crate for resilience.
- BigDecimal is the standard numeric type for financial data.
- `chrono` for all timestamp handling.
- `uuid` for unique identifiers.

## Testing

- Dev dependencies: `dotenv`, `rusty-hook`.
- The `MemoryDB` implementation in `datahub/store/mem/` is provided for testing embedded store logic without RocksDB.
