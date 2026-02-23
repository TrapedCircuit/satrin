use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Leverage {
    #[serde(rename = "cross")]
    Cross { value: f64 },
    #[serde(rename = "isolated")]
    Isolated { value: f64, raw_usd: f64 },
}

impl Leverage {
    pub fn value(&self) -> f64 {
        match self {
            Leverage::Cross { value } => *value,
            Leverage::Isolated { value, .. } => *value,
        }
    }

    pub fn is_isolated(&self) -> bool {
        matches!(self, Leverage::Isolated { .. })
    }

    pub fn raw_usd(&self) -> Option<f64> {
        match self {
            Leverage::Isolated { raw_usd, .. } => Some(*raw_usd),
            _ => None,
        }
    }
}
pub struct LiquidationUtils;

impl LiquidationUtils {
    pub fn max_to_maintenance_leverage(max_leverage: f64) -> f64 {
        max_leverage * 2.0
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_isolated_liquidation_price(
        mid: f64,
        float_side: f64,
        leverage: &Leverage,
        position_szi: f64,
        user_sz: f64,
        total_ntl_pos: f64,
        updated_position: f64,
        max_leverage: f64,
    ) -> Option<f64> {
        let mut user_szi = float_side * user_sz;
        let mut raw_usd = leverage.raw_usd().unwrap_or(0.0);
        let mut pos_szi = position_szi;

        // Handle offsetting trades
        {
            let is_trade_long = user_szi > 0.0;
            let is_pos_long = pos_szi > 0.0;
            let is_offsetting = is_trade_long != is_pos_long;

            if pos_szi != 0.0 && is_offsetting {
                let decrease_sz = user_szi.abs().min(pos_szi.abs());
                let decrease_szi = if user_szi < 0.0 { -decrease_sz } else { decrease_sz };
                let original_pos_abs = pos_szi.abs();
                let ntli = mid * pos_szi;
                let adjustment = (raw_usd + ntli) * (decrease_sz / original_pos_abs);

                raw_usd -= adjustment;
                user_szi -= decrease_szi;
                pos_szi += decrease_szi;
                raw_usd -= mid * decrease_szi;
            }
        }

        // Handle increasing position
        {
            let is_trade_long = user_szi > 0.0;
            let is_pos_long = pos_szi > 0.0;
            let is_increasing_pos = is_trade_long == is_pos_long;

            if pos_szi == 0.0 || is_increasing_pos {
                let ntl = (mid * user_szi).abs();
                let margin = ntl / leverage.value();
                raw_usd += margin;
                pos_szi += user_szi;
                raw_usd -= mid * user_szi;
            }
        }

        if pos_szi == 0.0 {
            raw_usd = 0.0;
        }

        let ntli = updated_position * mid;
        let account_value = ntli + raw_usd;
        let updated_pos_side_float = if updated_position > 0.0 { 1.0 } else { -1.0 };
        let correction = 1.0 - float_side / Self::max_to_maintenance_leverage(max_leverage);

        let liquidation_price = mid -
            (updated_pos_side_float *
                (account_value -
                    total_ntl_pos / Self::max_to_maintenance_leverage(max_leverage))) /
                updated_position.abs() /
                correction;

        if liquidation_price <= 0.0 || liquidation_price > 1e15 || updated_position == 0.0 {
            None
        } else {
            Some(liquidation_price)
        }
    }

    pub fn get_cross_liquidation_price(
        mark_px: f64,
        float_side: f64,
        live_account_value: f64,
        total_ntl_pos: f64,
        abs_position: f64,
        max_leverage: f64,
    ) -> Option<f64> {
        let correction = 1.0 - float_side / Self::max_to_maintenance_leverage(max_leverage);
        let liquidation_price = mark_px -
            (float_side *
                (live_account_value -
                    total_ntl_pos / Self::max_to_maintenance_leverage(max_leverage))) /
                abs_position /
                correction;

        if liquidation_price <= 0.0 || liquidation_price > 1e15 || abs_position == 0.0 {
            None
        } else {
            Some(liquidation_price)
        }
    }

    // /// Main function to estimate liquidation price
    // pub fn estimate_liquidation_price(
    //     &self,
    //     leverage: &Leverage,
    //     user_sz: f64,
    //     user_limit_px: f64,
    //     is_buy_order: bool,
    //     active_coin: &str,
    // ) -> Option<f64> {
    //     let asset_idx = self.coin_to_asset(active_coin)?;
    //     let position = self.coin_position(active_coin);
    //     let asset_ctx = self.asset_ctxs.get(asset_idx)?;

    //     let max_leverage = position
    //         .map(|p| p.max_leverage)
    //         .unwrap_or_else(|| self.meta.universe[asset_idx].max_leverage);

    //     let szi = position.map(|p| p.szi).unwrap_or(0.0);
    //     let account_value = self.clearinghouse_state.cross_margin_summary.account_value;
    //     let cross_maintenance_margin_used =
    // self.clearinghouse_state.cross_maintenance_margin_used;

    //     let side_info = Self::parse_side(is_buy_order);
    //     let updated_position = szi + side_info.float_side * user_sz;
    //     let abs_updated_position = updated_position.abs();

    //     let mut mark_px = asset_ctx.mark_px;

    //     let cross_maintenance_margin_remaining = account_value - cross_maintenance_margin_used +
    //         (szi.abs() * mark_px) / Self::max_to_maintenance_leverage(max_leverage);

    //     // Adjust mark price if user limit price is aggressive
    //     if (user_limit_px > mark_px) != is_buy_order {
    //         mark_px = user_limit_px;
    //     }

    //     let total_ntl_pos = user_limit_px * abs_updated_position;
    //     let position_side_info = Self::parse_side(updated_position > 0.0);

    //     match leverage {
    //         Leverage::Isolated { .. } => Self::get_isolated_liquidation_price(
    //             mark_px,
    //             side_info.float_side,
    //             leverage,
    //             szi,
    //             user_sz,
    //             total_ntl_pos,
    //             updated_position,
    //             max_leverage,
    //         ),
    //         Leverage::Cross { .. } => Self::get_cross_liquidation_price(
    //             mark_px,
    //             position_side_info.float_side,
    //             cross_maintenance_margin_remaining.max(total_ntl_pos / leverage.value()),
    //             total_ntl_pos,
    //             abs_updated_position,
    //             max_leverage,
    //         ),
    //     }
    // }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_cross_liquidation_price() {
        // {
        //     marginSummary: {
        //       accountValue: "4043815.874332",
        //       totalNtlPos: "6231507.4901999999",
        //       totalRawUsd: "10275323.3645319995",
        //       totalMarginUsed: "2077169.1634"
        //     },
        //     crossMarginSummary: {
        //       accountValue: "4043815.874332",
        //       totalNtlPos: "6231507.4901999999",
        //       totalRawUsd: "10275323.3645319995",
        //       totalMarginUsed: "2077169.1634"
        //     },
        //     crossMaintenanceMarginUsed: "124630.149804",
        //     withdrawable: "1966646.7109320001",
        //     assetPositions: [
        //       {
        //         type: "oneWay",
        //         position: {
        //           coin: "ETH",
        //           szi: "-1443.782",
        //           leverage: { type: "cross", value: 3 },
        //           entryPx: "4017.63",
        //           positionValue: "6231507.4901999999",
        //           unrealizedPnl: "-430915.069645",
        //           returnOnEquity: "-0.2228643413",
        //           liquidationPx: "6977.4013222326",
        //           marginUsed: "2077169.1634",
        //           maxLeverage: 25,
        //           cumFunding: {
        //             allTime: "-11522.295307",
        //             sinceOpen: "-10928.360813",
        //             sinceChange: "-8326.881957"
        //           }
        //         }
        //       }
        //     ],
        //     time: 1754985522582
        //   }
        let live_account_value: f64 = 4043815.874332 - 124630.149804 + 6_231_507.490_2 / 50.0;
        println!("live_account_value: {}", live_account_value);
        let compare = 6_231_507.490_2_f64 / 50.0;
        println!("compare: {}", compare);
        let liq_px = LiquidationUtils::get_cross_liquidation_price(
            4308.0,
            -1.0,
            live_account_value.max(compare),
            6_231_507.490_2,
            1443.782,
            50.0,
        );
        println!("liq_px: {:?}", liq_px);
    }
}
