use satrin_core::{
    datahub::redis::RedisClient,
    schema::orderbook::{order::Level2, snapshot::Snapshot},
};
use tokio::sync::oneshot;
use tracing::Instrument;

use crate::{
    config::WsConfig,
    websocket::{
        core::router::Router,
        downstream::DownStream,
        types::{
            books::{WsBook, WsBookDiff},
            errors::{WsError, WsResult},
            subscription::{Subscription, SubscriptionId},
            ws::WsOut,
        },
    },
};

pub struct RedisDownstream {
    router: Router,
    client: RedisClient,
}

impl RedisDownstream {
    pub async fn new(router: Router, config: &WsConfig) -> WsResult<Self> {
        let client = RedisClient::new(&config.redis_url)
            .await
            .map_err(|err| WsError::downstream("redis", err.to_string()))?;
        Ok(Self { router, client })
    }

    fn is_subscription_actived_except_me(
        &self,
        subscription_id: SubscriptionId,
        subscription: &Subscription,
    ) -> bool {
        self.router.inner().subscriptions.iter().any(|entry| {
            let (sub_id, (sub, _)) = entry.pair();
            *sub_id != subscription_id && sub == subscription
        })
    }

    pub fn l2book_handler(
        &self,
        subscription_id: SubscriptionId,
        subscription: Subscription,
        exchange: String,
        market_id: String,
        n_sig_figs: Option<u32>,
        mantissa: Option<u32>,
    ) {
        let client = self.client.clone();
        let router = self.router.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(tokio::time::Duration::from_millis(500));
            let mut err = Result::<_, WsError>::Ok(());

            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        let snapshot: Snapshot<Level2> = match client.get_snapshot(&exchange, &market_id).await {
                            Ok(Some(s)) => s,
                            Ok(None) => break err = Err(WsError::downstream("redis", "order book not found")),
                            Err(e) => break err = Err(WsError::downstream("redis", e.to_string())),
                        };
                        let ws_book = match WsBook::from_snapshot(&snapshot, n_sig_figs, mantissa, None, subscription_id) {
                            Ok(ws_book) => ws_book,
                            Err(e) => break err = Err(WsError::invalid_subscription_params(e)),
                        };
                        let message = WsOut::L2Book(ws_book);
                        let targets = router.get_subscription_ids(|sub| sub == &subscription);

                        if targets.is_empty() {
                            break;
                        }

                        for subscription_id in targets {
                            if router.send_to_subscription(subscription_id, message.clone()).is_err() {
                                tracing::warn!("Failed to send l2book message to subscription, already closed");
                            }
                        }
                    }
                }
            }

            // send error message and remove subscription mapping
            if let Err(e) = err {
                tracing::error!("Failed to send l2book message: {}", e);
                if let Err(send_err) = router
                    .send_to_subscription(subscription_id, e.to_ws_out())
                {
                    tracing::error!("Failed to publish l2book error message: {}", send_err);
                }
            }

            // remove subscription mapping
            router.remove_subscription_mapping(subscription_id);
        }.instrument(tracing::info_span!("l2book", subscription_id = subscription_id)));
    }

    pub fn bookdiff_handler(
        &self,
        subscription_id: SubscriptionId,
        subscription: Subscription,
        exchange: String,
        market_id: String,
        depth_percentage: f64,
    ) {
        let client = self.client.clone();
        let router = self.router.clone();
        tokio::spawn(async move {
            let mut err = Result::<_, WsError>::Ok(());
            let mut tick = tokio::time::interval(tokio::time::Duration::from_millis(3000));
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        let snapshot: Snapshot<Level2> = match client.get_snapshot(&exchange, &market_id).await {
                            Ok(Some(s)) => s,
                            Ok(None) => break err = Err(WsError::downstream("redis", "order book not found")),
                            Err(e) => break err = Err(WsError::downstream("redis", e.to_string())),
                        };
                        let ws_book = match WsBookDiff::from_snapshot(&snapshot, depth_percentage, subscription_id) {
                            Ok(ws_book) => ws_book,
                            Err(e) => break err = Err(WsError::invalid_subscription_params(e)),
                        };

                        let message = WsOut::BookDiff(ws_book);
                        let targets = router.get_subscription_ids(|sub| sub == &subscription);

                        if targets.is_empty() {
                            break;
                        }

                        for subscription_id in targets {
                            if router.send_to_subscription(subscription_id, message.clone()).is_err() {
                                tracing::warn!("Failed to send bookdiff message to subscription, already closed");
                            }
                        }
                    }
                }
            }

            // send error message
            if let Err(e) = err {
                tracing::error!("Failed to send bookdiff message: {}", e);
                if let Err(send_err) = router
                    .send_to_subscription(subscription_id, e.to_ws_out())
                {
                    tracing::error!("Failed to publish bookdiff error message: {}", send_err);
                }
            }

            // remove subscription mapping
            router.remove_subscription_mapping(subscription_id);
        }.instrument(tracing::info_span!("bookdiff", subscription_id = subscription_id)));
    }
}

impl DownStream for RedisDownstream {
    fn subscribe_types(&self) -> Vec<&'static str> {
        vec!["l2book", "bookdiff"]
    }

    fn subscribe(
        &self,
        subscription_id: SubscriptionId,
        subscription: &Subscription,
        _close_rx: oneshot::Receiver<()>,
    ) -> WsResult<()> {
        if self.is_subscription_actived_except_me(subscription_id, subscription) {
            tracing::warn!("Subscription Handler already actived: {:?}", subscription);
            return Ok(());
        }

        match subscription {
            Subscription::L2Book { exchange, market_id, n_sig_figs, mantissa } => {
                WsBook::validate_params(*n_sig_figs, *mantissa)
                    .map_err(WsError::invalid_subscription_params)?;
                self.l2book_handler(
                    subscription_id,
                    subscription.clone(),
                    exchange.clone(),
                    market_id.clone(),
                    *n_sig_figs,
                    *mantissa,
                );
            }
            Subscription::BookDiff { exchange, market_id, depth_percentage } => {
                let depth_percentage = WsBookDiff::validate_params(*depth_percentage)
                    .map_err(WsError::invalid_subscription_params)?;
                self.bookdiff_handler(
                    subscription_id,
                    subscription.clone(),
                    exchange.clone(),
                    market_id.clone(),
                    depth_percentage,
                );
            }
            _ => {
                return Err(WsError::invalid_subscription_params(format!(
                    "Invalid subscription type: {:?}",
                    subscription
                )));
            }
        }

        Ok(())
    }

    fn router(&self) -> &Router {
        &self.router
    }
}
