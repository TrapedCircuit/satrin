use anyhow::Result;
use bigdecimal::BigDecimal;
use satrin_core::{
    provider::wallet::cache::WalletUserCache,
    schema::{
        network::{
            Exchanges, Networks,
            hyperliquid::{HyperCore, Hyperliquid},
        },
        perps::perp_position::RawPerpPosition,
        user::activity::RawUserActivityEvent,
    },
    types::activity::{UserActivity, UserActivityEvent},
};

use crate::utils::{get_kafka_producer, get_postgres};

pub async fn persist_user_activities(
    wallet_user_cache: &WalletUserCache,
    mut events: Vec<UserActivity>,
) -> Result<usize> {
    let mut new_events = Vec::with_capacity(events.len());
    for event in events.iter_mut() {
        if wallet_user_cache.exists_user(&event.user_address).await {
            new_events.push(event);
        }
    }

    if new_events.is_empty() {
        return Ok(0);
    }

    let pg = get_postgres().await;

    for event in &new_events {
        if let UserActivityEvent::UpdateLeverage(update_leverage) = &event.event {
            let mut position = pg
                .query()
                .get_perp_position(
                    Networks::HyperCore.as_str(),
                    Exchanges::HyperLiquid.as_str(),
                    &update_leverage.perp_id,
                    &event.user_address,
                )
                .await?
                .unwrap_or(RawPerpPosition::new::<HyperCore, Hyperliquid>(
                    &update_leverage.perp_id,
                    &event.user_address,
                    &update_leverage.perp_id,
                    "USDC",
                    BigDecimal::from(0),
                    BigDecimal::from(0),
                    Some(update_leverage.leverage as i16),
                    update_leverage.margin_mode,
                    None,
                    None,
                    event.created_at,
                ));
            position.leverage = Some(update_leverage.leverage as i16);
            pg.query().upsert_perp_position(&position).await?;
        }
    }

    for event in new_events.iter_mut() {
        if let UserActivityEvent::PerpTrade(perp_trade) = &mut event.event {
            let leverage = pg
                .query()
                .get_perp_position_leverage(
                    Networks::HyperCore.as_str(),
                    Exchanges::HyperLiquid.as_str(),
                    &perp_trade.perp_id,
                    &event.user_address,
                )
                .await?;
            if let Some(leverage) = leverage {
                perp_trade.leverage = Some(leverage);
            }
        }
    }

    let acts =
        new_events.into_iter().map(|e| RawUserActivityEvent::from(e.clone())).collect::<Vec<_>>();

    let inserted = pg.query().insert_user_activities(&acts, Some(500)).await?;

    if inserted > 0 {
        tokio::spawn(async move {
            let kafka = get_kafka_producer().await;
            if let Err(e) = kafka.send_batch(&acts).await {
                tracing::error!("Failed to send user activities to Kafka: {}", e);
            }
        });
    }

    Ok(inserted as usize)
}
