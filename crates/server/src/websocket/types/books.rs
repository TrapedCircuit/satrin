use satrin_core::schema::orderbook::{order::Level2, snapshot::Snapshot};
use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};

use crate::websocket::types::subscription::SubscriptionId;

pub const LEVELS_LENGTH: usize = 40;

#[serde_as]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WsBook {
    pub exchange: String,
    pub market_id: String,
    pub time: i64,
    pub levels: [Vec<Level2>; 2],
    pub total_sz: [f64; 2],
    #[serde_as(as = "DisplayFromStr")]
    pub subscription_id: SubscriptionId,
}

#[serde_as]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WsBookDiff {
    #[serde_as(as = "DisplayFromStr")]
    pub subscription_id: SubscriptionId,
    pub exchange: String,
    pub market_id: String,
    pub time: i64,
    pub mid_price: f64,
    pub depth_percentage: f64,
    pub price_range: [f64; 2],
    pub bids: Vec<Level2>,
    pub asks: Vec<Level2>,
    pub total_sz: [f64; 2],
}

impl WsBook {
    pub fn validate_params(n_sig_figs: Option<u32>, mantissa: Option<u32>) -> Result<(), String> {
        if let Some(n) = n_sig_figs &&
            ![2, 3, 4, 5].contains(&n)
        {
            return Err("n_sig_figs must be 2, 3, 4, or 5".into());
        }
        if let Some(m) = mantissa {
            if n_sig_figs != Some(5) {
                return Err("mantissa can only be used when n_sig_figs is 5".into());
            }
            if ![1, 2, 5].contains(&m) {
                return Err("mantissa must be 1, 2, or 5".into());
            }
        }
        Ok(())
    }

    pub fn from_snapshot(
        snapshot: &Snapshot<Level2>,
        n_sig_figs: Option<u32>,
        mantissa: Option<u32>,
        max_levels: Option<usize>,
        subscription_id: SubscriptionId,
    ) -> Result<Self, String> {
        Self::validate_params(n_sig_figs, mantissa)?;

        let aggregated = snapshot.map_to_l2(
            max_levels.or(Some(LEVELS_LENGTH)),
            n_sig_figs,
            mantissa.map(u64::from),
        );
        let [bids, asks] = aggregated.orders();

        // Filter crossed orders using mid price
        let levels = match mid_price(bids, asks) {
            Some(mid) => [
                bids.iter().filter(|l| l.px <= mid).cloned().collect(),
                asks.iter().filter(|l| l.px >= mid).cloned().collect(),
            ],
            None => [bids.clone(), asks.clone()],
        };

        Ok(Self {
            exchange: snapshot.exchange.clone(),
            market_id: snapshot.pair_id.clone(),
            time: snapshot.updated_at,
            levels,
            total_sz: [snapshot.bid_size(), snapshot.ask_size()],
            subscription_id,
        })
    }
}

impl WsBookDiff {
    pub fn validate_params(depth_percentage: Option<u64>) -> Result<f64, String> {
        match depth_percentage {
            Some(5) => Ok(0.05),
            Some(10) => Ok(0.10),
            Some(15) => Ok(0.15),
            Some(_) => Err("depth_percentage must be 5, 10, or 15".into()),
            None => Ok(0.05),
        }
    }

    pub fn from_snapshot(
        snapshot: &Snapshot<Level2>,
        depth_percentage: f64,
        subscription_id: SubscriptionId,
    ) -> Result<Self, String> {
        if !(0.0..=1.0).contains(&depth_percentage) {
            return Err("depth_percentage must be between 0.0 and 1.0".into());
        }

        let [bids, asks] = snapshot.orders();
        let mid = mid_price(bids, asks)
            .ok_or_else(|| format!("No bid or ask levels for pair_id: {}", snapshot.pair_id))?;

        let range = mid * depth_percentage;
        let price_range = [mid - range, mid + range];

        let in_range = |l: &&Level2| l.px >= price_range[0] && l.px <= price_range[1];
        let bids: Vec<_> = bids.iter().filter(in_range).cloned().collect();
        let asks: Vec<_> = asks.iter().filter(in_range).cloned().collect();

        Ok(Self {
            subscription_id,
            exchange: snapshot.exchange.clone(),
            market_id: snapshot.pair_id.clone(),
            time: snapshot.updated_at,
            mid_price: mid,
            depth_percentage,
            price_range,
            total_sz: [bids.iter().map(|l| l.sz).sum(), asks.iter().map(|l| l.sz).sum()],
            bids,
            asks,
        })
    }
}

fn mid_price(bids: &[Level2], asks: &[Level2]) -> Option<f64> {
    let best_bid = bids.iter().map(|l| l.px).reduce(f64::max)?;
    let best_ask = asks.iter().map(|l| l.px).reduce(f64::min)?;
    Some((best_bid + best_ask) / 2.0)
}
