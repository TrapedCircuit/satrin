use std::collections::HashMap;

use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

use crate::{
    config::WsConfig,
    websocket::{
        core::router::Router,
        downstream::{kafka::KafkaDownstream, redis::RedisDownstream},
        types::{
            errors::{WsError, WsResult},
            subscription::{Subscription, SubscriptionId},
        },
    },
};

pub mod kafka;
pub mod redis;

pub trait DownStream: 'static + Send + Sync {
    fn subscribe_types(&self) -> Vec<&'static str>;

    fn subscribe(
        &self,
        subscription_id: SubscriptionId,
        subscription: &Subscription,
        close_rx: oneshot::Receiver<()>,
    ) -> WsResult<()>;

    fn unsubscribe(
        &self,
        subscription_id: SubscriptionId,
        close_tx: Option<oneshot::Sender<()>>,
    ) -> WsResult<()> {
        match close_tx {
            Some(close_tx) => {
                if close_tx.send(()).is_err() {
                    tracing::error!("Failed to send close signal {}", subscription_id);
                }
            }
            None => {
                return Err(WsError::SubscriptionNotFound { subscription_id });
            }
        }
        Ok(())
    }

    fn router(&self) -> &Router;
}

pub struct DownStreams {
    redis: RedisDownstream,
    kafka: KafkaDownstream,
    downstream_rx: mpsc::Receiver<DownStreamCmd>,
    close_txs: HashMap<SubscriptionId, (&'static str, oneshot::Sender<()>)>,
}

impl DownStreams {
    pub async fn new(
        router: &Router,
        config: &WsConfig,
        downstream_rx: mpsc::Receiver<DownStreamCmd>,
    ) -> WsResult<Self> {
        Ok(Self {
            redis: RedisDownstream::new(router.clone(), config).await?,
            kafka: KafkaDownstream::new(router.clone(), config.kafka.clone()).await?,
            downstream_rx,
            close_txs: HashMap::new(),
        })
    }

    pub fn run(mut self) -> JoinHandle<()> {
        tokio::spawn(async move {
            while let Some(cmd) = self.downstream_rx.recv().await {
                if let Err(e) = cmd.execute(&mut self) {
                    tracing::error!("Failed to execute downstream command: {}", e);
                }
            }
        })
    }
}

type DownStreamTask = Box<dyn FnOnce(&mut DownStreams) -> WsResult<()> + Send>;

pub struct DownStreamCmd {
    task: DownStreamTask,
}

impl DownStreamCmd {
    fn new<F>(f: F) -> Self
    where
        F: FnOnce(&mut DownStreams) -> WsResult<()> + Send + 'static,
    {
        Self { task: Box::new(f) }
    }

    fn execute(self, streams: &mut DownStreams) -> WsResult<()> {
        (self.task)(streams)
    }

    pub fn subscribe(
        subscription_id: SubscriptionId,
        subscription: Subscription,
        ack_tx: oneshot::Sender<WsResult<()>>,
    ) -> Self {
        Self::new(move |streams: &mut DownStreams| {
            let (close_tx, close_rx) = oneshot::channel();
            streams.close_txs.insert(subscription_id, (subscription.tag(), close_tx));
            tracing::info!("Subscribed to {}, {:?}", subscription_id, subscription);

            // TODO(ethan): Add support for multiple downstreams, now we only support redis and
            // kafka
            let result = if streams.redis.subscribe_types().contains(&subscription.tag()) {
                streams.redis.subscribe(subscription_id, &subscription, close_rx)
            } else if streams.kafka.subscribe_types().contains(&subscription.tag()) {
                streams.kafka.subscribe(subscription_id, &subscription, close_rx)
            } else {
                Err(WsError::UnsupportedMessage {
                    message: format!("Unsupported subscription type: {}", subscription.tag()),
                })
            };

            // Ignore send error as receiver may be dropped (e.g., connection closed)
            let _ = ack_tx.send(result);

            Ok(())
        })
    }

    pub fn unsubscribe(
        subscription_id: SubscriptionId,
        ack_tx: oneshot::Sender<WsResult<()>>,
    ) -> Self {
        Self::new(move |streams: &mut DownStreams| {
            // Handle concurrent unsubscribe: subscription may already be removed
            let Some((tag, close_tx)) = streams.close_txs.remove(&subscription_id) else {
                tracing::warn!("Subscription {} already unsubscribed", subscription_id);
                // Ignore send error as receiver may be dropped
                let _ = ack_tx.send(Ok(()));
                return Ok(());
            };

            let result = if streams.redis.subscribe_types().contains(&tag) {
                streams.redis.unsubscribe(subscription_id, Some(close_tx))
            } else if streams.kafka.subscribe_types().contains(&tag) {
                streams.kafka.unsubscribe(subscription_id, Some(close_tx))
            } else {
                Err(WsError::SubscriptionNotFound { subscription_id })
            };

            // Ignore send error as receiver may be dropped (e.g., connection closed)
            let _ = ack_tx.send(result);

            Ok(())
        })
    }
}
