use std::{collections::HashMap, ops::Deref};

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
        state::{
            books::{BookEntry, OrderBooks, is_spot},
            spot_meta::SpotMeta,
        },
    },
    utils::find_value,
};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SpotBooks(Vec<(u64, SpotBook)>);

impl Deref for SpotBooks {
    type Target = Vec<(u64, SpotBook)>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpotBook {
    pub asset_idx: u64,
    pub books: OrderBooks,
    pub last_price: u64,
}

impl SpotBooks {
    /// Convert single spot book for persistence
    pub fn convert_single_spot_book(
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
        // let filter_px = all_mids.get_mid(market_id);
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
            let px = BookEntry::get_spot_ui_price(limit_px, sz_decimals);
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
            let px = BookEntry::get_spot_ui_price(limit_px, sz_decimals);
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

    pub fn convert_books_to_spot_books(
        books: &SpotBooks,
        timestamp: i64,
        meta: &SpotMeta,
    ) -> Vec<Snapshot<Level2>> {
        let mut results = Vec::new();

        for (asset_idx, universe_item) in meta.universe.iter().enumerate() {
            if let Some(book_orders) = books.get_book_orders(asset_idx as u64) {
                let sz_decimals = match meta.get_token_by_universe_name(&universe_item.name) {
                    Some(token) => token.sz_decimals,
                    None => continue,
                };

                let book = Self::convert_single_spot_book(
                    &universe_item.name,
                    book_orders,
                    sz_decimals,
                    timestamp,
                );
                results.push(book);
            }
        }

        results
    }

    pub fn from_rmpv_value(value: &rmpv::Value) -> anyhow::Result<Self> {
        let spots = value.as_array().ok_or(anyhow::anyhow!("spots is not an array"))?;

        let mut spot_books = Vec::with_capacity(spots.len());
        for spot in spots {
            let asset_idx = find_value(spot, "asset")
                .and_then(|v| v.as_u64())
                .ok_or(anyhow::anyhow!("asset is not a number"))?;
            let last_price = find_value(spot, "last_trade_px")
                .and_then(|v| v.as_array().and_then(|a| a[0].as_u64()))
                .unwrap_or(0);
            let books = find_value(spot, "book_orders").unwrap();
            let books = OrderBooks::from_rmpv_value(books).unwrap();

            let spot_book = SpotBook { asset_idx, books, last_price };
            spot_books.push((asset_idx, spot_book));
        }

        Ok(Self(spot_books))
    }

    pub fn get_spot_book(&self, asset_idx: u64) -> Option<&SpotBook> {
        self.0.iter().find(|(idx, _)| *idx == asset_idx).map(|(_, book)| book)
    }

    pub fn get_last_price(&self, asset_idx: u64) -> u64 {
        self.get_spot_book(asset_idx).map(|book| book.last_price).unwrap_or(0)
    }

    pub fn get_book_orders(&self, asset_idx: u64) -> Option<&OrderBooks> {
        self.0.iter().find(|(idx, _)| *idx == asset_idx).map(|(_, book)| &book.books)
    }

    pub fn get_book_orders_mut(&mut self, asset_idx: u64) -> Option<&mut OrderBooks> {
        self.0.iter_mut().find(|(idx, _)| *idx == asset_idx).map(|(_, book)| &mut book.books)
    }

    pub fn apply_update(
        &mut self,
        order_status: &HyperBlock<OrderStatusEvent>,
        order_diff: &HyperBlock<RawBookDiffEvent>,
        meta: &SpotMeta,
    ) -> anyhow::Result<Vec<u64>> {
        assert_eq!(order_status.block_number, order_diff.block_number);

        let mut diffs = order_diff.events.iter().collect::<std::collections::VecDeque<_>>();

        let mut order_map = order_status
            .events
            .iter()
            .filter_map(|event| {
                if event.is_inserted_into_book() { Some((event.order.oid, event)) } else { None }
            })
            .collect::<std::collections::HashMap<_, _>>();

        let mut delta_asset_idxs = Vec::new();

        while let Some(diff) = diffs.pop_front() {
            let coin = &diff.coin;

            if !is_spot(coin) {
                continue;
            }

            let spot_token = match meta.get_token_by_universe_name(coin) {
                Some(token) => token,
                None => continue,
            };

            let universe_idx = spot_token.spots[0];
            let sz_decimal = spot_token.sz_decimals;

            let oid = diff.oid;

            match &diff.raw_book_diff {
                RawBookDiff::New { sz } => {
                    if let Some(book_orders) = self.get_book_orders_mut(universe_idx) &&
                        let Some(order) = order_map.remove(&oid)
                    {
                        let mut book_entry = order.try_into_spot_book_entry(sz_decimal)?;
                        let sz_scaled = sz * BigDecimal::from(10u64.pow(sz_decimal as u32));
                        book_entry.size =
                            sz_scaled.to_u64().ok_or(anyhow::anyhow!("sz overflow"))?;
                        book_orders.insert_book_entry(book_entry);
                    }
                }
                RawBookDiff::Update { orig_sz, new_sz } => {
                    if let Some(book_orders) = self.get_book_orders_mut(universe_idx) {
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
                    if let Some(book_orders) = self.get_book_orders_mut(universe_idx) {
                        book_orders.remove_book_entry(oid);
                    }
                }
            }

            delta_asset_idxs.push(universe_idx);
        }

        Ok(delta_asset_idxs)
    }

    pub fn apply_order_status(
        &mut self,
        order_status_block: &HyperBlock<OrderStatusEvent>,
        meta: &SpotMeta,
    ) -> anyhow::Result<()> {
        for event in order_status_block.events.iter() {
            let order = &event.order;

            let spot_token = match meta.get_token_by_universe_name(&order.coin) {
                Some(token) => token,
                None => continue,
            };

            let sz_decimal = spot_token.sz_decimals;
            let universe_idx = spot_token.spots[0];

            match event.status.as_str() {
                "filled" => {
                    if let Some(book_orders) = self.get_book_orders_mut(universe_idx) {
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
                    if let Some(book_orders) = self.get_book_orders_mut(universe_idx) {
                        let book_entry = event.try_into_spot_book_entry(sz_decimal)?;
                        book_orders.insert_book_entry(book_entry);
                    }
                }
                "canceled" => {
                    if let Some(book_orders) = self.get_book_orders_mut(universe_idx) {
                        book_orders.remove_book_entry(order.oid);
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        types::state::{
            State,
            spot_books::{SpotBook, SpotBooks},
        },
        utils::find_value,
    };
    use std::io::Read;

    #[test]
    fn test_from_rmpv_value() {
        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";

        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let exchange = find_value(&value, "exchange").unwrap();
        let spot_books = find_value(exchange, "spot_books").unwrap();

        let spot_books = SpotBooks::from_rmpv_value(spot_books).unwrap();

        let hype_books = spot_books.get_spot_book(107).unwrap();
        println!("hype_books: {:?}", hype_books.last_price);

        let write_file = std::fs::File::create("examples/spot_books.json").unwrap();
        serde_json::to_writer_pretty(write_file, &spot_books).unwrap();
    }

    #[test]
    fn test_convert_books_to_spot_books() {
        dotenv::dotenv().ok();

        let path = "/home/ethan/hlnode/hyperliquid_data/abci_state.rmp";

        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer).unwrap();

        let mut cursor = std::io::Cursor::new(&buffer);
        let value: rmpv::Value = rmpv::decode::read_value(&mut cursor).unwrap();

        let state = State::from_rmpv_value(&value).unwrap();

        let eth_books = state.spot_books.get_spot_book(142).unwrap();
        println!("ask size: {}", eth_books.books.ask_size());
        println!("bid size: {}", eth_books.books.bid_size());

        let write_file = std::fs::File::create("examples/eth_books.json").unwrap();
        serde_json::to_writer_pretty(write_file, &eth_books).unwrap();

        let converted_spot_books = SpotBooks::convert_books_to_spot_books(
            &state.spot_books,
            state.context.time.and_utc().timestamp_millis(),
            &state.spot_meta,
        );

        println!("ask size: {}", converted_spot_books[142].ask_size());
        println!("bid size: {}", converted_spot_books[142].bid_size());

        let write_file = std::fs::File::create("examples/converted_spot_books.json").unwrap();
        serde_json::to_writer_pretty(write_file, &converted_spot_books).unwrap();
    }

    #[test]
    fn test_get_books_from_json() {
        let path = "examples/eth_books.json";

        let file = std::fs::File::open(path).unwrap();
        let reader = std::io::BufReader::new(file);
        let eth: SpotBook = serde_json::from_reader(reader).unwrap();

        let min_ask = eth.books.asks.iter().min_by_key(|(_, entry)| entry.limit_px).unwrap();
        let max_bid = eth.books.bids.iter().max_by_key(|(_, entry)| entry.limit_px).unwrap();

        println!("min_ask: {:?}", min_ask);
        println!("max_bid: {:?}", max_bid);

        let mid_price = (min_ask.1.limit_px + max_bid.1.limit_px) / 2;

        println!("mid_price: {:?}", mid_price);
    }
}
