use std::{
    collections::{HashMap, VecDeque},
    ops::{Deref, DerefMut},
    str::FromStr,
};

use alloy::primitives::Address;
use bigdecimal::{BigDecimal, ToPrimitive, Zero};
use satrin_core::{
    schema::{
        network::hyperliquid::Hyperliquid,
        orderbook::{order::Level2, snapshot::Snapshot},
    },
    types::Exchange,
};
use serde::{Deserialize, Serialize};

use crate::{
    types::{
        block::{
            HyperBlock,
            order_status::OrderStatusEvent,
            raw_book_diff::{RawBookDiff, RawBookDiffEvent},
        },
        state::meta::PerpMeta,
    },
    utils::find_value,
};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PerpsBooks(pub(crate) Vec<(u16, OrderBooks)>);

impl Deref for PerpsBooks {
    type Target = Vec<(u16, OrderBooks)>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for PerpsBooks {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl PerpsBooks {
    /// Convert single perp book for persistence
    pub fn convert_single_perp_book(
        market_id: &str,
        book_orders: &OrderBooks,
        sz_decimals: u8,
        timestamp: i64,
    ) -> Snapshot<Level2> {
        // Pre-allocate with estimated capacity to avoid reallocation
        let bid_count = book_orders.bids.len();
        let ask_count = book_orders.asks.len();
        let mut bid_buckets: HashMap<u64, (u64, u64)> = HashMap::with_capacity(bid_count);
        let mut ask_buckets: HashMap<u64, (u64, u64)> = HashMap::with_capacity(ask_count);
        let mut raw_total_sz: u64 = 0;

        // Get mid price from ctx early for filtering during aggregation
        // let _filter_px = all_mids.get_mid(market_id);
        let filter_px: Option<f64> = None;

        // Aggregate bids by price level
        for entry in book_orders.bids.values() {
            let bucket = bid_buckets.entry(entry.limit_px).or_insert((0, 0));
            bucket.0 += entry.size;
            bucket.1 += 1;
            raw_total_sz += entry.size;
        }

        // Aggregate asks by price level
        for entry in book_orders.asks.values() {
            let bucket = ask_buckets.entry(entry.limit_px).or_insert((0, 0));
            bucket.0 += entry.size;
            bucket.1 += 1;
            raw_total_sz += entry.size;
        }

        // Convert to Level2 format with filtering and pre-allocated capacity
        let mut bids: Vec<Level2> = Vec::with_capacity(bid_buckets.len());
        for (limit_px, (total_sz, order_count)) in bid_buckets {
            let px = BookEntry::get_ui_price(limit_px, sz_decimals);
            let sz = BookEntry::get_ui_size(total_sz, sz_decimals);

            // Filter during construction instead of retain
            if px > 0.0 && sz > 0.0 {
                if let Some(filter_px) = filter_px {
                    if px <= filter_px {
                        bids.push(Level2 { px, sz, n: order_count });
                    }
                } else {
                    bids.push(Level2 { px, sz, n: order_count });
                }
            }
        }

        let mut asks: Vec<Level2> = Vec::with_capacity(ask_buckets.len());
        for (limit_px, (total_sz, order_count)) in ask_buckets {
            let px = BookEntry::get_ui_price(limit_px, sz_decimals);
            let sz = BookEntry::get_ui_size(total_sz, sz_decimals);

            // Filter during construction instead of retain
            if px > 0.0 && sz > 0.0 {
                if let Some(filter_px) = filter_px {
                    if px >= filter_px {
                        asks.push(Level2 { px, sz, n: order_count });
                    }
                } else {
                    asks.push(Level2 { px, sz, n: order_count });
                }
            }
        }

        // Sort by price (bids descending, asks ascending)
        bids.sort_unstable_by(|a, b| b.px.total_cmp(&a.px));
        asks.sort_unstable_by(|a, b| a.px.total_cmp(&b.px));

        let total_sz = BookEntry::get_ui_size(raw_total_sz, sz_decimals);

        let exchange = if let Some((exchange, _)) = market_id.split_once(':') {
            exchange.to_string()
        } else {
            Hyperliquid::EXCHANGE_NAME.to_string()
        };

        Snapshot {
            exchange,
            pair_id: market_id.to_string(),
            total_sz,
            updated_at: timestamp,
            orders: [bids, asks],
        }
    }

    /// Convert Books to Vec<Snapshot<Level2>> for persistence
    pub fn convert_books_to_perp_books(
        books: &PerpsBooks,
        timestamp: i64,
        meta: &PerpMeta,
    ) -> Vec<Snapshot<Level2>> {
        let mut results = Vec::new();

        for (asset_id, universe_item) in meta.iter_universe_with_asset_id() {
            if let Some(book_orders) = books.get_book_orders(asset_id as u16) {
                let book = Self::convert_single_perp_book(
                    &universe_item.name,
                    book_orders,
                    universe_item.sz_decimals as u8,
                    timestamp,
                );
                results.push(book);
            }
        }

        results
    }

    pub fn is_equal(&self, other: &PerpsBooks) -> anyhow::Result<(u64, u64)> {
        let mut is_not_equal_cnt = 0;
        let mut equal_cnt = 0;
        for (idx, book_orders) in self.0.iter() {
            let other_book_orders = other
                .get_book_orders(*idx)
                .ok_or(anyhow::anyhow!("not same because of missing book_orders {idx}"))?;

            for (oid, entry) in book_orders.asks.iter() {
                match other_book_orders.asks.get(oid) {
                    Some(other_entry) => {
                        if entry != other_entry {
                            is_not_equal_cnt += 1;
                        } else {
                            equal_cnt += 1;
                        }
                    }
                    None => {
                        is_not_equal_cnt += 1;
                    }
                }
            }

            for (oid, entry) in book_orders.bids.iter() {
                match other_book_orders.bids.get(oid) {
                    Some(other_entry) => {
                        if entry != other_entry {
                            is_not_equal_cnt += 1;
                        } else {
                            equal_cnt += 1;
                        }
                    }
                    None => {
                        is_not_equal_cnt += 1;
                    }
                }
            }
        }

        Ok((is_not_equal_cnt, equal_cnt))
    }

    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let books_values = value.as_array().ok_or(anyhow::anyhow!("invalid books"))?;

        let mut books = Vec::with_capacity(books_values.len());
        for item in books_values {
            let asset_idx = find_value(item, "asset")
                .and_then(|v| v.as_u64())
                .ok_or(anyhow::anyhow!("invalid asset_idx"))? as u16;
            let book_orders_value =
                find_value(item, "book_orders").ok_or(anyhow::anyhow!("invalid book_orders"))?;
            let book_orders = OrderBooks::from_rmpv_value(book_orders_value)?;

            books.push((asset_idx, book_orders));
        }

        Ok(Self(books))
    }

    pub fn get_book_orders(&self, asset_idx: u16) -> Option<&OrderBooks> {
        self.0.iter().find(|(idx, _)| *idx == asset_idx).map(|(_, book_orders)| book_orders)
    }

    pub fn get_book_orders_mut(&mut self, asset_idx: u16) -> Option<&mut OrderBooks> {
        self.0.iter_mut().find(|(idx, _)| *idx == asset_idx).map(|(_, book_orders)| book_orders)
    }

    pub fn apply_update(
        &mut self,
        order_status: &HyperBlock<OrderStatusEvent>,
        order_diff: &HyperBlock<RawBookDiffEvent>,
        meta: &PerpMeta,
    ) -> anyhow::Result<Vec<u16>> {
        assert_eq!(order_status.block_number, order_diff.block_number);

        let mut diffs = order_diff.events.iter().collect::<VecDeque<_>>();

        let mut order_map = order_status
            .events
            .iter()
            .filter_map(|event| {
                if event.is_inserted_into_book() { Some((event.order.oid, event)) } else { None }
            })
            .collect::<HashMap<_, _>>();

        let mut delta_asset_idxs = Vec::new();

        while let Some(diff) = diffs.pop_front() {
            let asset_idx = match meta.get_perp_asset_id(&diff.coin) {
                Some(idx) => idx as u16,
                None => continue,
            };
            let sz_decimal = match meta.get_perp_sz_decimals_by_asset_id(asset_idx as u64) {
                Some(sz_decimal) => sz_decimal as u8,
                None => continue,
            };

            let oid = diff.oid;
            let coin = &diff.coin;

            if is_spot(coin) {
                continue;
            }

            match &diff.raw_book_diff {
                RawBookDiff::New { sz } => {
                    if let Some(book_orders) = self.get_book_orders_mut(asset_idx) &&
                        let Some(order) = order_map.remove(&oid)
                    {
                        let mut book_entry = order.try_into_book_entry(sz_decimal)?;
                        let sz_scaled = sz * BigDecimal::from(10u64.pow(sz_decimal as u32));
                        book_entry.size =
                            sz_scaled.to_u64().ok_or(anyhow::anyhow!("sz overflow"))?;
                        book_orders.insert_book_entry(book_entry);
                    }
                }
                RawBookDiff::Update { orig_sz, new_sz } => {
                    if let Some(book_orders) = self.get_book_orders_mut(asset_idx) {
                        if new_sz == &BigDecimal::from(0) {
                            book_orders.remove_book_entry(oid);
                        } else {
                            let orig_sz_scaled =
                                orig_sz * BigDecimal::from(10u64.pow(sz_decimal as u32));
                            let new_sz_scaled =
                                new_sz * BigDecimal::from(10u64.pow(sz_decimal as u32));
                            book_orders.update_book_entry(
                                oid,
                                orig_sz_scaled
                                    .to_u64()
                                    .ok_or(anyhow::anyhow!("orig_sz overflow"))?,
                                new_sz_scaled.to_u64().ok_or(anyhow::anyhow!("new_sz overflow"))?,
                            );
                        }
                    }
                }
                RawBookDiff::Remove => {
                    if let Some(book_orders) = self.get_book_orders_mut(asset_idx) {
                        book_orders.remove_book_entry(oid);
                    }
                }
            }

            delta_asset_idxs.push(asset_idx);
        }

        Ok(delta_asset_idxs)
    }

    pub fn apply_order_status(
        &mut self,
        order_status_block: &HyperBlock<OrderStatusEvent>,
        meta: &PerpMeta,
    ) -> anyhow::Result<()> {
        for event in order_status_block.events.iter() {
            let order = &event.order;
            let asset_idx = match meta.get_perp_asset_id(&order.coin) {
                Some(idx) => idx as u16,
                None => continue,
            };
            let sz_decimal = match meta.get_perp_sz_decimals_by_asset_id(asset_idx as u64) {
                Some(sz_decimal) => sz_decimal,
                None => continue,
            };

            match event.status.as_str() {
                "filled" => {
                    if let Some(book_orders) = self.get_book_orders_mut(asset_idx) {
                        if order.sz.is_zero() {
                            book_orders.remove_book_entry(order.oid);
                        } else {
                            let orig_sz =
                                &order.orig_sz * BigDecimal::from(10u64.pow(sz_decimal as u32));
                            let new_sz = &order.sz * BigDecimal::from(10u64.pow(sz_decimal as u32));
                            let orig_sz =
                                orig_sz.to_u64().ok_or(anyhow::anyhow!("orig_sz overflow"))?;
                            let new_sz =
                                new_sz.to_u64().ok_or(anyhow::anyhow!("new_sz overflow"))?;
                            book_orders.update_book_entry(order.oid, orig_sz, new_sz);
                        }
                    }
                }
                "open" => {
                    if let Some(book_orders) = self.get_book_orders_mut(asset_idx) {
                        let book_entry = event.try_into_book_entry(sz_decimal as u8)?;
                        book_orders.insert_book_entry(book_entry);
                    }
                }
                "canceled" => {
                    if let Some(book_orders) = self.get_book_orders_mut(asset_idx) {
                        book_orders.remove_book_entry(order.oid);
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookEntry {
    /// order id
    pub oid: u64,
    /// size of the order
    pub size: u64,
    /// original size of the order, !!!if not filled, this will be the same as size
    pub orig_size: u64,
    /// limit price of the order
    pub limit_px: u64,
    /// user who placed the order
    pub user: Address,
    /// direction of the order
    pub dir: BookDirection,
    /// time in force of the order
    pub tif: Option<String>,
    /// timestamp of the order
    pub ts: u64,
    /// child order id
    pub child_oid: Option<String>,
}

impl PartialEq for BookEntry {
    fn eq(&self, other: &Self) -> bool {
        self.oid == other.oid &&
            self.size == other.size &&
            self.orig_size == other.orig_size &&
            self.limit_px == other.limit_px &&
            self.dir == other.dir &&
            self.ts == other.ts
    }
}

impl Eq for BookEntry {}

impl BookEntry {
    pub fn get_ui_price(limit_px: u64, sz_decimals: u8) -> f64 {
        let first = limit_px as f64;
        let div = 10u64.pow(6 - sz_decimals as u32) as f64;
        first / div
    }

    pub fn get_spot_ui_price(limit_px: u64, sz_decimals: u8) -> f64 {
        let first = limit_px as f64;
        let div = 10u64.pow(8 - sz_decimals as u32) as f64;
        first / div
    }

    pub fn get_ui_size(size: u64, sz_decimals: u8) -> f64 {
        size as f64 / 10u64.pow(sz_decimals as u32) as f64
    }

    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let oid = find_value(value, "o")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid oid"))?;
        let size = find_value(value, "r")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid size"))?;
        let user = find_value(value, "u")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid user"))?;
        let user = Address::from_str(user).map_err(|e| anyhow::anyhow!("invalid user: {}", e))?;
        let tif = find_value(value, "tif").and_then(|v| v.as_str()).map(|v| v.to_string());

        let current = find_value(value, "c").ok_or(anyhow::anyhow!("invalid current"))?;

        let orig_size = find_value(current, "S")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid orig_size"))?;

        let limit_px = find_value(current, "l")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid limit {}", value))?;

        let dir = find_value(current, "s")
            .and_then(|v| v.as_str())
            .ok_or(anyhow::anyhow!("invalid dir"))?;

        let dir = match dir {
            "A" => BookDirection::Ask,
            "B" => BookDirection::Bid,
            _ => anyhow::bail!("invalid dir: {}", dir),
        };

        let ts = find_value(current, "t")
            .and_then(|v| v.as_u64())
            .ok_or(anyhow::anyhow!("invalid ts"))?;

        let child_oid = find_value(current, "c").and_then(|v| v.as_str()).map(|v| v.to_string());

        Ok(Self { oid, size, orig_size, limit_px, user, dir, tif, ts, child_oid })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBooks {
    /// oid -> entry
    pub asks: HashMap<u64, BookEntry>,
    /// oid -> entry
    pub bids: HashMap<u64, BookEntry>,
}

impl OrderBooks {
    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let book_orders = value.as_map().ok_or(anyhow::anyhow!("invalid book_orders"))?;

        let mut asks = HashMap::with_capacity(book_orders.len());
        let mut bids = HashMap::with_capacity(book_orders.len());

        for (_, entry) in book_orders {
            let book_entry = BookEntry::from_rmpv_value(entry)?;
            let oid = book_entry.oid;
            let dir = book_entry.dir;

            match dir {
                BookDirection::Ask => {
                    asks.insert(oid, book_entry);
                }
                BookDirection::Bid => {
                    bids.insert(oid, book_entry);
                }
            }
        }

        Ok(Self { asks, bids })
    }

    pub fn get_book_entry(&self, oid: u64) -> Option<&BookEntry> {
        self.asks.get(&oid).or_else(|| self.bids.get(&oid))
    }

    pub fn get_book_entry_mut(&mut self, oid: u64) -> Option<&mut BookEntry> {
        self.asks.get_mut(&oid).or_else(|| self.bids.get_mut(&oid))
    }

    pub fn insert_book_entry(&mut self, book_entry: BookEntry) {
        match book_entry.dir {
            BookDirection::Ask => {
                self.asks.insert(book_entry.oid, book_entry);
            }
            BookDirection::Bid => {
                self.bids.insert(book_entry.oid, book_entry);
            }
        }
    }

    pub fn remove_book_entry(&mut self, oid: u64) {
        self.asks.remove(&oid);
        self.bids.remove(&oid);
    }

    pub fn update_book_entry(&mut self, oid: u64, orig_sz: u64, new_sz: u64) {
        if let Some(book_entry) = self.get_book_entry_mut(oid) {
            book_entry.orig_size = orig_sz;
            book_entry.size = new_sz;
        }
    }

    pub fn ask_size(&self) -> u64 {
        self.asks.values().map(|entry| entry.size).sum()
    }

    pub fn bid_size(&self) -> u64 {
        self.bids.values().map(|entry| entry.size).sum()
    }

    pub fn mid_price(&self) -> u64 {
        let min_ask = self.asks.values().min_by_key(|entry| entry.limit_px).unwrap();
        let max_bid = self.bids.values().max_by_key(|entry| entry.limit_px).unwrap();

        (min_ask.limit_px + max_bid.limit_px) / 2
    }
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum BookDirection {
    Ask,
    Bid,
}

pub(crate) fn is_spot(coin: &String) -> bool {
    coin.starts_with('@') || coin == "PURR/USDC"
}
