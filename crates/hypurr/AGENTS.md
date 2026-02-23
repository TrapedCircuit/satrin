# satrin-hypurr

## Overview

`satrin-hypurr` is a high-performance Hyperliquid blockchain data indexer that reads directly from local node files. Unlike `satrin-indexer` which uses HTTP/WebSocket APIs, `satrin-hypurr` watches the file system for new blockchain data, parses it with SIMD-accelerated JSON and MessagePack decoders, and processes it through a pipeline of specialized processors.

It handles: order books, trades, liquidations, positions, leaderboards, portfolios, vaults, spot holders, and sub-accounts.

## Architecture

```
satrin-hypurr/
└── src/
    ├── main.rs              # Entry point — orchestrates all components
    ├── lib.rs               # Module exports
    ├── config.rs            # Configuration singleton (env vars)
    ├── global_ctxs.rs       # Global context manager (perp/spot metadata)
    ├── health.rs            # Health check server
    ├── notifier.rs          # Pub/sub notification system
    ├── utils.rs             # Utility functions
    ├── cache/
    │   ├── block_cache.rs   # Circular buffer block cache
    │   └── spot_token_map.rs # Spot token mapping cache
    ├── watcher/             # File system watchers
    │   ├── file_watcher.rs  # Single file watcher
    │   ├── dir_watcher.rs   # Directory watcher (newest file)
    │   └── dir_group_watcher.rs # Group directory watcher
    ├── parsers/             # Data parsers
    │   ├── mod.rs           # Parser orchestration
    │   ├── state.rs         # ABCI state parser (MessagePack)
    │   └── tailer.rs        # Block tailer (SIMD JSON, file tailing)
    ├── processors/          # Business logic processors
    │   ├── mod.rs           # Processor trait + builder
    │   ├── books.rs         # Order book processor
    │   ├── common.rs        # Shared processor utilities
    │   ├── leaderboard.rs   # Leaderboard processor
    │   ├── liquidation.rs   # Liquidation processor
    │   ├── misc_events.rs   # Miscellaneous events processor
    │   ├── node_fills.rs    # Trade fills processor
    │   ├── portfolio.rs     # Portfolio processor
    │   ├── position_leverage.rs # Position leverage processor
    │   ├── spot_holders.rs  # Spot token holders processor
    │   ├── sub_accounts.rs  # Sub-account processor
    │   └── vaults.rs        # Vault processor
    └── types/               # Type definitions
        ├── mod.rs
        ├── actions/         # Action types (leverage updates, etc.)
        ├── activity.rs      # User activity types
        ├── block/           # Block types with SIMD JSON parsing
        │   ├── mod.rs       # HyperBlock + BatchableBlock trait
        │   ├── fill.rs      # Trade fill types
        │   ├── misc.rs      # Misc event types
        │   ├── order_status.rs # Order status types
        │   └── raw_book_diff.rs # Order book diff types
        ├── common.rs        # Common type aliases
        ├── liquidation.rs   # Liquidation types
        ├── state/           # State types (from MessagePack)
        │   ├── mod.rs       # Top-level state
        │   ├── books.rs     # Order book state
        │   ├── meta.rs      # Metadata state
        │   ├── position.rs  # Position state
        │   ├── spot.rs      # Spot state
        │   ├── spot_books.rs # Spot order book state
        │   ├── spot_meta.rs # Spot metadata state
        │   ├── staking.rs   # Staking state
        │   ├── sub_account.rs # Sub-account state
        │   ├── user.rs      # User state
        │   └── vault.rs     # Vault state
        └── trade.rs         # Trade types
```

## Startup Flow (`main.rs`)

1. **Global allocator**: `tikv-jemallocator::Jemalloc` (non-MSVC targets)
2. Load env vars → init tracing
3. Initialize services:
   - Redis client
   - Kafka producer (creates topics)
   - ClickHouse client
   - PostgreSQL client
   - Health check server (port from config, default 8080)
4. Set up file watchers for:
   - `abci_state.rmp` — ABCI state snapshot (MessagePack)
   - `node_fills_by_block/hourly/{day}/{hour}` — Trade fills
   - `node_order_statuses_by_block/hourly/{day}/{hour}` — Order statuses
   - `misc_events_by_block/hourly/{day}/{hour}` — Misc events
   - `node_raw_book_diffs_by_block/hourly/{day}/{hour}` — Book diffs
   - `replica_cmds` — Actions/commands
5. Initialize global contexts (perp/spot metadata, refreshed every 10s)
6. Start parsers (subscribe to watchers)
7. Start processors (subscribe to parsers)
8. Initialize wallet user cache
9. Run all components concurrently via `tokio::select!`
10. Graceful shutdown on Ctrl-C

## Data Pipeline

```
File System (Hyperliquid Node Data)
    │
    ├─ abci_state.rmp ─────────→ State Parser (MessagePack)
    │                              ├─ Order books (perp + spot)
    │                              ├─ User positions
    │                              ├─ Vault state
    │                              └─ Staking state
    │
    ├─ node_fills_by_block/ ───→ Block Tailer (SIMD JSON)
    │                              └─ Node Fills Processor → ClickHouse + Kafka
    │
    ├─ node_order_statuses/ ───→ Block Tailer (SIMD JSON)
    │                              └─ (Order status processing)
    │
    ├─ misc_events_by_block/ ──→ Block Tailer (SIMD JSON)
    │                              └─ Misc Events Processor → ClickHouse
    │
    ├─ node_raw_book_diffs/ ───→ Block Tailer (SIMD JSON)
    │                              └─ Books Processor → Redis
    │
    └─ replica_cmds/ ──────────→ Actions Parser
                                   └─ Position Leverage Processor → ClickHouse

Processors → Data Stores
    ├─ Books Processor         → Redis (l2book snapshots)
    ├─ Node Fills Processor    → ClickHouse (trades) + Kafka (user activity)
    ├─ Liquidation Processor   → Redis (liquidation data)
    ├─ Leaderboard Processor   → Redis / PostgreSQL
    ├─ Portfolio Processor     → PostgreSQL
    ├─ Position Leverage       → ClickHouse (position snapshots)
    ├─ Spot Holders Processor  → ClickHouse / PostgreSQL
    ├─ Sub Accounts Processor  → Redis
    └─ Vaults Processor        → PostgreSQL / ClickHouse
```

## Module: `watcher/` — File System Monitoring

Uses the `notify` crate for file system events with custom watcher types:

- **`FileWatcher`** — Monitors a single file (e.g., `abci_state.rmp`). Polls modification time, broadcasts on change.
- **`DirWatcher`** — Monitors directories for the newest file by date/hour pattern (`hourly/{yyyymmdd}/{hour}`).
- **`DirGroupWatcher`** — Multi-level directory watching with three-level comparison (timestamp, date, block number).

**File comparison strategies**: `ByNumLike`, `ByIsoTimestamp`, `ByString`.
**Search policies**: `Recursive`, `NonRecursive` (fixed-depth with `FileCmp`).

## Module: `parsers/` — Data Parsing

### State Parser (`state.rs`)

- Decodes `abci_state.rmp` using `rmpv` (MessagePack).
- Extracts full exchange state: perp books, spot books, user states, vaults, staking.
- Runs in `spawn_blocking` to avoid blocking async runtime.
- Provides initial block height for other parsers.

### Block Tailer (`tailer.rs`)

- Tails block files using SIMD JSON (`simd-json`).
- **`BatchableBlock` trait** — Batch parsing with `memchr` for newline detection.
- Processes 128MB chunks with leftover handling.
- Skip-to-height optimization for catching up.
- Integrates with file watchers for new file discovery.

## Module: `processors/` — Business Logic

Each processor implements the `Processor` trait with `run()`, `name()`, `build()` methods.
Built using a builder pattern via `AnyProcessor` enum.

| Processor | Input | Output | Storage |
|-----------|-------|--------|---------|
| `BooksProcessor` | Book diffs + state | L2 order book snapshots | Redis |
| `NodeFillsProcessor` | Trade fills | Trades + user activity | ClickHouse, Kafka |
| `LiquidationProcessor` | State + fills | Liquidation events | Redis |
| `LeaderboardProcessor` | State + fills | Leaderboard rankings | Redis, PostgreSQL |
| `PortfolioProcessor` | State | User portfolios | PostgreSQL |
| `PositionLeverageProcessor` | Actions | Position snapshots | ClickHouse |
| `SpotHoldersProcessor` | State | Token holder data | ClickHouse, PostgreSQL |
| `SubAccountsProcessor` | State | Sub-account data | Redis |
| `VaultsProcessor` | State | Vault data | PostgreSQL, ClickHouse |
| `MiscEventsProcessor` | Misc events | Processed events | ClickHouse |

## Module: `cache/` — Caching

- **`BlockCache`** — Circular buffer for block caching. Uses modulo-based indexing for order book synchronization.
- **`SpotTokenMap`** — Token ID to token metadata mapping cache.

## Module: `global_ctxs.rs` — Global Contexts

- Maintains shared perp and spot metadata.
- Updated every 10 seconds via Hyperliquid HTTP API.
- WebSocket subscription for real-time metadata updates.
- Thread-safe via `Arc<RwLock<>>`.

## Module: `notifier.rs` — Pub/Sub System

Internal notification system for decoupling components:

- `Notifier<T>` — Publisher that broadcasts to multiple subscribers.
- Subscribers receive data via `tokio::sync::broadcast` channel.
- Automatic cleanup of disconnected subscribers.

## Embedded Store (RocksDB)

Used for persistent local state:

- **`last_processed_round`** (`u64`) — Singleton value tracking the last processed block for actions parsing.
- Enables resumption from the last checkpoint on restart.
- Accessed via `RocksDB::open_singleton::<u64>("last_processed_round")`.

## Configuration (`config.rs`)

Loaded from environment variables via `OnceLock` singleton:

| Env Variable | Description | Default |
|---|---|---|
| `HL_DIR` | Base directory for Hyperliquid node data | — |
| `WATCH_INTERVAL_SECS` | File watch poll interval | `60` |
| `PUSH_BOOKS_INTERVAL_MILLIS` | Book persistence interval (ms) | `500` |
| `REDIS_URL` | Redis connection URL | — |
| `PG_URL` | PostgreSQL connection URL | — |
| `PG_MAX_CONNECTIONS` | Max PG pool connections | `100` |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka bootstrap servers | — |
| `KAFKA_API_KEY` | Kafka SASL API key | — |
| `KAFKA_API_SECRET` | Kafka SASL API secret | — |
| `CLICKHOUSE_URL` | ClickHouse URL | — |
| `CLICKHOUSE_USER` | ClickHouse username | — |
| `CLICKHOUSE_PASSWORD` | ClickHouse password | — |
| `CLICKHOUSE_DATABASE` | ClickHouse database | — |
| `STATE_SAVE_INTERVAL_BLOCKS` | RocksDB state save interval | `10000` |
| `HEALTH_PORT` | Health check port | `8080` |
| `WALLET_REDIS_URL` | Wallet Redis URL | — |
| `COINGLASS_API_KEY` | CoinGlass API key | — |

## Dependencies on `satrin-core`

```toml
features = ["datahub", "hyperliquid", "embeded", "clique-wallet", "coinglass"]
```

### Used Components

- **DataHub**: `PostgresClient`, `ClickHouseClient`, `RedisClient`, `KafkaProducer`.
- **Embedded**: `RocksDB` for persistent local state.
- **Providers**: Hyperliquid `HttpClient` / `WsClient`, CoinGlass API, wallet cache.
- **Schema**: All schema types (trades, perps, pools, positions, orderbooks, vaults, etc.).
- **Types**: Network, Exchange, and all domain traits.
- **Utilities**: `setup_tracing()`.

## Performance Optimizations

- **jemalloc** — Custom global allocator for better memory management.
- **SIMD JSON** — `simd-json` crate for fast JSON parsing of block data.
- **MessagePack** — `rmpv` for efficient binary state deserialization.
- **`memchr`** — SIMD-accelerated newline detection for batch parsing.
- **Circular buffer** — `BlockCache` for O(1) block access.
- **Batch processing** — Data buffered and flushed periodically.
- **`spawn_blocking`** — CPU-intensive parsing runs on blocking threads.
- **128MB chunk reads** — Large file processing with leftover handling.

## Patterns and Conventions

- **Watcher → Parser → Processor Pipeline** — Clean separation of concerns with pub/sub decoupling.
- **Processor Trait** — All processors implement a common interface with builder pattern construction.
- **`Notifier<T>`** — Broadcast-based pub/sub for inter-component communication.
- **File Watching Strategies** — Multiple watcher types for different file organization patterns.
- **Graceful Shutdown** — Ctrl-C handler for clean process termination.
- **Checkpoint Resume** — RocksDB-persisted block height for crash recovery.
