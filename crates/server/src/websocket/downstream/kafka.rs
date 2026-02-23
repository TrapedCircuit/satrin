use std::str::FromStr;

use satrin_core::datahub::kafka::{KafkaConfig, KafkaConsumer, OffsetReset};
use tokio::sync::oneshot;

use crate::{
    config::WsKafkaConfig,
    websocket::{
        core::router::Router,
        types::{
            errors::{WsError, WsResult},
            subscription::{Subscription, SubscriptionId},
        },
    },
};

pub struct KafkaDownstream {
    router: Router,
    config: WsKafkaConfig,
}

impl KafkaDownstream {
    pub async fn new(router: Router, config: WsKafkaConfig) -> anyhow::Result<Self> {
        let downstream = Self { router, config };

        downstream.spawn_consumer().await?;
        Ok(downstream)
    }

    async fn spawn_consumer(&self) -> anyhow::Result<()> {
        let router = self.router.clone();
        let config = self.config.clone();

        tokio::spawn(async move {
            if let Err(e) = Self::run_consumer(router, config).await {
                tracing::error!("Kafka downstream consumer exited: {:?}", e);
            }
        });

        Ok(())
    }

    async fn run_consumer(_router: Router, config: WsKafkaConfig) -> anyhow::Result<()> {
        let kafka_config =
            KafkaConfig::confluent(config.bootstrap_servers, config.api_key, config.api_secret);
        let _consumer = KafkaConsumer::builder(&kafka_config, config.group_id)
            .auto_commit(config.enable_auto_commit)
            .session_timeout_ms(config.session_timeout_ms as u64)
            .offset_reset(OffsetReset::from_str(&config.auto_offset_reset).unwrap())
            .multi();

        Ok(())
    }
}

impl super::DownStream for KafkaDownstream {
    fn subscribe_types(&self) -> Vec<&'static str> {
        vec!["user_notifications"]
    }

    fn subscribe(
        &self,
        _subscription_id: SubscriptionId,
        subscription: &Subscription,
        close_rx: oneshot::Receiver<()>,
    ) -> WsResult<()> {
        // Kafka subscriptions currently do not spawn per-subscription tasks, so we can
        // drop the close receiver immediately.
        drop(close_rx);

        match subscription {
            Subscription::UserNotifications { .. } => Ok(()),
            _ => Err(WsError::unsupported_message(format!(
                "Unsupported subscription type for Kafka downstream: {:?}",
                subscription
            ))),
        }
    }

    fn unsubscribe(
        &self,
        _subscription_id: SubscriptionId,
        close_tx: Option<oneshot::Sender<()>>,
    ) -> WsResult<()> {
        if let Some(close_tx) = close_tx {
            let _ = close_tx.send(());
        }
        Ok(())
    }

    fn router(&self) -> &Router {
        &self.router
    }
}
