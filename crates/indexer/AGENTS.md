# satrin-indexer

## Overview

`satrin-indexer` is a multi-chain blockchain data indexer that polls and subscribes to DEX protocols, enriches metadata from third-party APIs, and persists structured data to PostgreSQL, ClickHouse, and Redis. It currently indexes **Hyperliquid (HyperCore)** and **Lighter DEX** perpetual and spot markets.

## Architecture

```
satrin-indexer/
└── src/
    ├── main.rs           # Entry point — orchestrates all indexers
    ├── lib.rs            # Module exports
    ├── config.rs         # Configuration singleton (env vars)
    ├── healthz.rs        # HTTP health check server (/hz)
    ├── utils.rs          # Singleton DB clients (Postgres, Redis, ClickHouse, CMC)
    ├── hypercore/        # Hyperliquid ecosystem indexer (ACTIVE)
    │   ├── mod.rs        # HypercoreIndexer — main orchestrator
    │   ├── perp.rs       # Perpetual futures indexing
    │   ├── spot.rs       # Spot token/pool indexing
    │   ├── image.rs      # Image download & GCS upload
    │   ├── utils.rs      # Symbol extraction for HIP-3 perps
    │   └── types/        # Type definitions (LegacyPerp, HIP-3 perps, SpotToken, SpotPool)
    ├── lighter/          # Lighter DEX indexer (ACTIVE)
    │   └── mod.rs        # LighterIndexer — order book + market stats
    ├── hyperevm/         # HyperEVM indexer (COMMENTED OUT)
    │   ├── mod.rs, indexer.rs, utils.rs
    │   ├── hyperbeat/    # ERC4626 vault indexing
    │   └── hyperswap/    # HyperSwap V3 pool events
    └── solana/           # Solana DEX indexer (COMMENTED OUT)
        ├── mod.rs, indexer.rs, utils.rs
        └── dex/          # DEX event parsers
            ├── meteora_dlmm/   # Meteora DLMM events
            ├── pumpfun/        # PumpFun events
            └── pumpswap/       # PumpSwap events
```

## Startup Flow (`main.rs`)

1. Load env vars via `dotenv` → init tracing
2. Initialize singleton clients: PostgreSQL, Redis, ClickHouse
3. Spawn health check HTTP server (configurable port, default 3000)
4. Start indexers concurrently via `tokio::select!`:
   - `HypercoreIndexer::run()` — Hyperliquid perps + spot
   - `LighterIndexer::run()` — Lighter DEX perps

## Data Pipeline

```
Blockchain APIs (HTTP + WebSocket)
    │
    ├─ Hyperliquid
    │   ├─ Perp metadata (HTTP poll / 5 min) ──→ Postgres + ClickHouse
    │   ├─ Perp state (WS subscription)       ──→ ClickHouse (1s flush)
    │   ├─ Spot metadata (HTTP poll / 60s)     ──→ Postgres + ClickHouse
    │   └─ Spot state (HTTP poll / 5s)         ──→ ClickHouse (5s flush)
    │
    └─ Lighter DEX
        ├─ Order book (HTTP poll / 15s)        ──→ Postgres + ClickHouse
        └─ Market stats (WS subscription)      ──→ ClickHouse (5s flush)

Third-party APIs
    └─ CoinMarketCap (on-demand, 1h cooldown) ──→ Postgres (token metadata enrichment)

Image Pipeline
    └─ Hyperliquid CDN → download → GCS upload (10 min cooldown)
```

## Module: `hypercore/` — Hyperliquid Indexer

### Perpetual Futures (`perp.rs`)

- **`handle_perp_metas_static`**: Polls perp universe metadata every 5 minutes. Processes legacy perps and HIP-3 perps (xyz, flx, vntl, hyna, km, abcd exchanges). Enriches via CoinMarketCap API. Persists to Postgres and ClickHouse.
- **`handle_perp_webdata_static`**: Subscribes to `AllDexsAssetCtxsSubscription` WebSocket. Receives real-time mark price, OI, funding, volume. Fetches liquidity from Redis snapshots. Persists `PerpStateStatisticWithMeta` to ClickHouse every 1 second.

### Spot Tokens (`spot.rs`)

- **`handle_spot_static`**: Polls spot metadata every 60 seconds. Processes spot pools and tokens. Enriches via CoinMarketCap. Persists to Postgres and ClickHouse.
- **`handle_spot_webdata_static`**: Polls spot state every 5 seconds. Extracts pool statistics (price, liquidity, volume). Persists to ClickHouse every 5 seconds.

### Type System (`types/`)

- **`LegacyPerp`** — Standard Hyperliquid perpetual.
- **HIP-3 Perps** — `XyzPerp`, `FlxPerp`, `VntlPerp`, `HynaPerp`, `KmPerp`, `AbcdPerp` (macro-generated via `define_hip3_perp!`).
- **`Asset`** — Perp asset metadata (implements `Token` + `PerpAsset` traits).
- **`SpotToken`** / **`SpotPool`** — Spot token and pool types.
- **`PerpMetaMgr`** — Manages perp universe metadata and DEX ordering.

### Image Handling (`image.rs`)

- Downloads token images from Hyperliquid CDN.
- Uploads to GCS bucket.
- 10-minute cooldown per image to avoid repeated downloads.

## Module: `lighter/` — Lighter DEX Indexer

- **`handle_order_book_poll`**: Polls order book details every 15 seconds. Normalizes symbols (e.g., `1000PEPE` → `kPEPE`). Creates/updates perps in Postgres. Copies images from Hyperliquid if available.
- **`handle_market_stats`**: Subscribes to `market_stats` WebSocket stream. Updates state snapshot with mark price, OI, volume, funding rate.
- State snapshots persisted to ClickHouse every 5 seconds.

## Modules: `hyperevm/` and `solana/` (Currently Disabled)

These modules are present in source but commented out in `lib.rs`:

- **`hyperevm/`** — HyperEVM event indexing: HyperSwap V3 pools, HyperBeat ERC4626 vaults.
- **`solana/`** — Solana DEX indexing: Meteora DLMM, PumpFun, PumpSwap event parsing with account deserialization.

## Configuration (`config.rs`)

Loaded from environment variables via `OnceLock` singleton:

| Env Variable | Description | Default |
|---|---|---|
| `PORT` | Health check server port | `3000` |
| `PG_URL` | PostgreSQL connection URL | — |
| `MAX_DB_CONNECTIONS` | Max PG pool connections | `300` |
| `REDIS_URL` | Redis connection URL | — |
| `CLICKHOUSE_URL` | ClickHouse server URL | — |
| `CLICKHOUSE_USER` | ClickHouse username | — |
| `CLICKHOUSE_PASSWORD` | ClickHouse password | — |
| `CLICKHOUSE_DATABASE` | ClickHouse database name | — |
| `CMC_API_KEY` | CoinMarketCap API key | — |
| `GCS_BASE_URL` | GCS static files base URL | `https://static.test.superstack.xyz/files` |
| `STATIC_DIR` | Local static file directory | `/static-bucket` |

## Dependencies on `satrin-core`

```toml
features = ["datahub", "hyperliquid", "lighter", "coinmarketcap"]
```

### Used Components

- **Providers**: `HttpClient` / `WsClient` for Hyperliquid and Lighter; `CoinMarketCapProvider`.
- **DataHub**: `PostgresClient`, `ClickHouseClient`, `RedisClient`.
- **Schema**: `RawPerp`, `RawPerpAsset`, `RawToken`, `RawPool`, `PerpStateStatisticWithMeta`, `PoolStateStatisticWithMeta`.
- **Types**: `Network`, `Exchange`, `Token`, `Perp`, `PerpAsset`, `Pool`.
- **Network defs**: `HyperCore`, `Hyperliquid`, `Lighter`.
- **Utilities**: `setup_tracing()`, `value_float_to_decimal()`.

## Patterns and Conventions

- **Singleton Clients** — `OnceCell` / `OnceLock` for thread-safe lazy initialization of DB clients.
- **Batch Processing** — Uses `batch_insert!` macro for buffered persistence. ClickHouse: 100k rows, Postgres: 3-5k rows.
- **Cooldown Management** — `quick_cache` for rate-limiting image downloads (10 min) and CMC API calls (1 hour).
- **Error Handling** — `anyhow::Result` with `tracing` logging. Graceful degradation on non-critical errors (continue indexing).
- **Macro-Generated Types** — `define_hip3_perp!` generates boilerplate for HIP-3 perp variants.
- **Metadata → Postgres, Time-series → ClickHouse** — Clear separation of storage concerns.
