use bigdecimal::{BigDecimal, ToPrimitive};
use itertools::Itertools;
use std::collections::{BTreeMap, HashMap};

use crate::{
    schema::orderbook::{linklist::LinkedList, order::Level2, snapshot::Snapshot},
    types::{orderbook::InnerOrder, trade::Side},
};

pub mod linklist;
pub mod order;
pub mod snapshot;

type Px = BigDecimal;
type OrderIter<'a, O> =
    Box<dyn Iterator<Item = (&'a Px, &'a LinkedList<<O as InnerOrder>::Oid, O>)> + 'a>;

#[inline]
fn bd_to_f64(bd: &BigDecimal) -> f64 {
    bd.to_f64().unwrap_or_default()
}

#[derive(Debug, Clone)]
pub struct OrderBook<O: InnerOrder> {
    pub exchange: String,
    pub pair_id: String,

    pub oid_to_side_px: HashMap<O::Oid, (Side, Px)>,
    pub bids: BTreeMap<Px, LinkedList<O::Oid, O>>,
    pub asks: BTreeMap<Px, LinkedList<O::Oid, O>>,
}

impl<O: InnerOrder> OrderBook<O> {
    pub fn new(exchange: impl Into<String>, pair_id: impl Into<String>) -> Self {
        Self {
            exchange: exchange.into(),
            pair_id: pair_id.into(),
            oid_to_side_px: HashMap::new(),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    pub fn total_sz(&self) -> f64 {
        let sum_side = |book: &BTreeMap<Px, LinkedList<O::Oid, O>>| {
            book.values().fold(0.0, |acc, orders| {
                orders.fold(acc, |total, order| *total += bd_to_f64(&order.sz()))
            })
        };
        sum_side(&self.bids) + sum_side(&self.asks)
    }

    pub fn add_order(&mut self, order: O) {
        let resting_book = match order.side() {
            Side::Ask => &mut self.asks,
            Side::Bid => &mut self.bids,
        };
        if bd_to_f64(&order.sz()) > 0.0 {
            self.oid_to_side_px.insert(order.oid(), (order.side(), order.limit_px()));
            add_order_to_book(resting_book, order);
        }
    }

    /// Convert to snapshot with prioritized orders first (bids desc, asks asc by price)
    pub fn to_snapshot(&self) -> Snapshot<O> {
        let bids = self.bids.iter().rev().flat_map(|(_, l)| l.iter().cloned()).collect_vec();
        let asks = self.asks.iter().flat_map(|(_, l)| l.iter().cloned()).collect_vec();
        Snapshot {
            exchange: self.exchange.clone(),
            pair_id: self.pair_id.clone(),
            total_sz: self.total_sz(),
            updated_at: chrono::Utc::now().timestamp_millis(),
            orders: [bids, asks],
        }
    }

    pub fn from_snapshot(snapshot: Snapshot<O>) -> Self {
        let mut book = Self::new(snapshot.exchange(), snapshot.pair_id());
        for order in snapshot.into_orders().into_iter().flatten() {
            book.add_order(order);
        }
        book
    }

    pub fn map_to_l2(
        &self,
        n_levels: Option<usize>,
        n_sig_figs: Option<u32>,
        mantissa: Option<u64>,
    ) -> Snapshot<Level2> {
        let bids = &self.bids;
        let asks = &self.asks;
        let bids = map_to_l2_levels(bids, Side::Bid, n_levels, n_sig_figs, mantissa);
        let asks = map_to_l2_levels(asks, Side::Ask, n_levels, n_sig_figs, mantissa);

        let total_sz: f64 = bids.iter().chain(&asks).map(|l| l.sz).sum();
        let updated_at = chrono::Utc::now().timestamp_millis();
        Snapshot {
            exchange: self.exchange.clone(),
            pair_id: self.pair_id.clone(),
            total_sz,
            updated_at,
            orders: [bids, asks],
        }
    }
}

fn add_order_to_book<O: InnerOrder>(map: &mut BTreeMap<Px, LinkedList<O::Oid, O>>, order: O) {
    let (oid, limit_px) = (order.oid(), order.limit_px());
    map.entry(limit_px).or_default().push_back(oid, order);
}

#[must_use]
fn l2_levels_to_l2_levels(
    levels: &[Level2],
    side: Side,
    n_levels: Option<usize>,
    n_sig_figs: Option<u32>,
    mantissa: Option<u64>,
) -> Vec<Level2> {
    let mut new_levels = Vec::new();
    if n_levels == Some(0) {
        return new_levels;
    }
    let mut cur_level: Option<Level2> = None;
    for level in levels {
        if build_l2_level(
            &mut cur_level,
            &mut new_levels,
            n_levels,
            n_sig_figs,
            mantissa,
            side,
            level.clone(),
        ) {
            break;
        }
    }
    new_levels.extend(cur_level.take());
    new_levels
}

fn map_to_l2_levels<O: InnerOrder>(
    orders: &BTreeMap<Px, LinkedList<O::Oid, O>>,
    side: Side,
    n_levels: Option<usize>,
    n_sig_figs: Option<u32>,
    mantissa: Option<u64>,
) -> Vec<Level2> {
    let mut levels = Vec::new();
    if n_levels == Some(0) {
        return levels;
    }
    let mut cur_level: Option<Level2> = None;
    let order_iter: OrderIter<O> = match side {
        Side::Ask => Box::new(orders.iter()),
        Side::Bid => Box::new(orders.iter().rev()),
    };
    for (px, orders) in order_iter {
        let sz = orders.fold(0.0, |sz, order| *sz += bd_to_f64(&order.sz()));
        let n = orders.len() as u64;
        if build_l2_level(
            &mut cur_level,
            &mut levels,
            n_levels,
            n_sig_figs,
            mantissa,
            side,
            Level2 { px: bd_to_f64(px), sz, n },
        ) {
            break;
        }
    }
    levels.extend(cur_level.take());
    levels
}

pub(super) fn build_l2_level(
    cur_level: &mut Option<Level2>,
    levels: &mut Vec<Level2>,
    n_levels: Option<usize>,
    n_sig_figs: Option<u32>,
    mantissa: Option<u64>,
    side: Side,
    level: Level2,
) -> bool {
    let new_bucket = cur_level.as_ref().is_none_or(|c| match side {
        Side::Ask => level.px > c.px,
        Side::Bid => level.px < c.px,
    });
    if new_bucket {
        let bucket_px = bucket(level.px, side, n_sig_figs, mantissa);
        levels.extend(cur_level.take());
        if n_levels == Some(levels.len()) {
            return true;
        }
        *cur_level = Some(Level2 { px: bucket_px, sz: level.sz, n: level.n });
    } else if let Some(c) = cur_level.as_mut() {
        c.sz += level.sz;
        c.n += level.n;
    }
    false
}

#[allow(clippy::cast_possible_truncation)]
#[allow(clippy::cast_sign_loss)]
fn bucket(px: f64, side: Side, n_sig_figs: Option<u32>, mantissa: Option<u64>) -> f64 {
    let Some(n) = n_sig_figs else { return px };
    let m = mantissa.unwrap_or(1) as f64;
    let digs = num_digits(px);
    let p = digs.saturating_sub(n);
    let inc = m * 10f64.powi(p as i32);
    match side {
        Side::Ask => (px / inc).ceil() * inc,
        Side::Bid => (px / inc).floor() * inc,
    }
}

#[allow(clippy::cast_possible_truncation)]
#[allow(clippy::cast_sign_loss)]
fn num_digits(px: f64) -> u32 {
    if px == 0.0 { 1 } else { px.abs().log10().floor() as u32 + 1 }
}
