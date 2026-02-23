# satrin backend

## Overview

Satrin is a high-performance blockchain data infrastructure backend built in Rust. It indexes, aggregates, and serves DeFi market data — currently supporting **Hyperliquid** (perpetuals + spot), **Lighter DEX** (perpetuals), and extensible to Solana and HyperEVM.

The system provides real-time and historical data for perpetual futures, spot markets, order books, OHLCV candles, liquidations, positions, and user activity through a REST API and WebSocket API.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      Data Sources                                │
│  Hyperliquid (HTTP/WS)  ·  Lighter (HTTP/WS)  ·  Node Files    │
│  CoinMarketCap  ·  CoinGecko  ·  CoinGlass  ·  Solscan        │
└────────────┬─────────────────────┬──────────────────────────────┘
             │                     │
     ┌───────▼───────┐    ┌───────▼───────┐
     │ satrin-indexer │    │ satrin-hypurr │
     │  (API-based)  │    │ (file-based)  │
     └───────┬───────┘    └───────┬───────┘
             │                     │
     ┌───────▼─────────────────────▼───────┐
     │         Storage Layer               │
     │  PostgreSQL · ClickHouse · Redis    │
     │            · Kafka                  │
     └───────┬─────────────────────────────┘
             │
     ┌───────▼────────────┐
     │ satrin-aggregator   │
     │ (statistics engine) │
     └───────┬────────────┘
             │
     ┌───────▼───────┐
     │ satrin-server  │
     │ REST + WS API │
     └───────────────┘
```

## Crates

| Crate | Type | Description |
|-------|------|-------------|
| [`satrin-core`](crates/core/) | Library | Shared data models, database abstractions (PostgreSQL, ClickHouse, Redis, Kafka), blockchain provider clients, embedded RocksDB store, and domain traits |
| [`satrin-indexer`](crates/indexer/) | Binary | Multi-chain data indexer using HTTP/WebSocket APIs — indexes Hyperliquid perps & spot, Lighter DEX perps, enriches metadata via CoinMarketCap |
| [`satrin-hypurr`](crates/hypurr/) | Binary | High-performance Hyperliquid node data indexer — reads local files with SIMD JSON/MessagePack, processes order books, trades, liquidations, positions, vaults |
| [`satrin-aggregator`](crates/aggregator/) | Binary | Statistics aggregation engine — computes windowed statistics (M15 to D7) from ClickHouse time-series data, stores results in PostgreSQL |
| [`satrin-server`](crates/server/) | Binary (x2) | Client-facing API layer — `api` binary serves REST endpoints, `websocket` binary serves real-time subscriptions |

## Data Flow

1. **Indexing**: `satrin-indexer` polls blockchain APIs and `satrin-hypurr` watches local node files to collect market data.
2. **Storage**: Metadata is stored in **PostgreSQL**, time-series data in **ClickHouse**, real-time snapshots in **Redis**, events streamed via **Kafka**.
3. **Aggregation**: `satrin-aggregator` reads ClickHouse data, computes windowed statistics across 6 timeframes (M15, M30, H1, H4, D1, D7), and writes results to PostgreSQL.
4. **Serving**: `satrin-server` exposes REST endpoints for market listings, statistics, candles, order books, and WebSocket subscriptions for real-time data.

## Supported Networks & Exchanges

| Network | Exchange | Perps | Spot | Status |
|---------|----------|-------|------|--------|
| HyperCore | Hyperliquid (Legacy) | Yes | Yes | Active |
| HyperCore | HIP-3 DEXes (xyz, flx, vntl, hyna, km, abcd) | Yes | — | Active |
| Lighter | Lighter | Yes | — | Active |
| HyperEVM | HyperSwap V3, HyperBeat | — | Yes | Disabled |
| Solana | PumpFun, PumpSwap, Meteora DLMM | — | Yes | Disabled |

## Tech Stack

- **Language**: Rust (Edition 2024)
- **Async Runtime**: Tokio
- **Web Framework**: Axum
- **Databases**: PostgreSQL (sqlx), ClickHouse, Redis, RocksDB
- **Message Queue**: Apache Kafka (rdkafka)
- **EVM**: Alloy (Ethereum interactions)
- **Solana**: solana-sdk v3
- **DeFi**: Uniswap V3 SDK
- **Performance**: jemalloc, simd-json, memchr
- **Serialization**: serde, MessagePack (rmpv), bincode, CBOR (ciborium)

## API Endpoints

### REST API (`satrin-server/api`)

| Endpoint | Description |
|----------|-------------|
| `GET /api/v1/perps` | List perp assets with filtering and sorting |
| `GET /api/v1/perps/asset/{network}/{asset_id}` | Perp asset detail |
| `GET /api/v1/perps/{exchange}/{perp_id}/info` | Perp market statistics |
| `GET /api/v1/perps/{exchange}/{perp_id}/books` | Order book snapshot |
| `GET /api/v1/perps/{exchange}/{perp_id}/candles` | OHLCV candlestick data |
| `GET /api/v1/perps/{exchange}/{perp_id}/holders` | Position holders |
| `GET /api/v1/perps/{exchange}/{perp_id}/liquidation` | Liquidation data |
| `GET /api/v1/spots` | List spot tokens with filtering and sorting |
| `GET /api/v1/spots/token/{network}/{token_id}` | Token detail |
| `GET /api/v1/spots/{exchange}/{pool_id}/info` | Pool statistics |
| `GET /api/v1/spots/{exchange}/{pair_id}/books` | Spot order book |
| `GET /api/v1/spots/{exchange}/{pair_id}/candles` | Spot OHLCV candles |

### WebSocket API (`satrin-server/websocket`)

| Subscription | Description |
|-------------|-------------|
| `l2Book` | Level 2 order book snapshots (500ms) |
| `bookDiff` | Order book diff updates (3s) |
| `userNotifications` | User-specific notifications |

## Development

### Prerequisites

- Rust (Edition 2024)
- PostgreSQL
- ClickHouse
- Redis
- Apache Kafka
- CMake (for rdkafka)

### Building

```bash
cargo build --release
```

### Running

Each service requires environment variables for database connections. See the AGENTS.md in each crate for configuration details:

```bash
# Indexer
cargo run --bin indexer

# Hypurr (requires local Hyperliquid node data)
cargo run --bin hypurr

# Aggregator
cargo run --bin aggregator

# REST API
cargo run --bin api

# WebSocket server
cargo run --bin websocket
```
# satrin
