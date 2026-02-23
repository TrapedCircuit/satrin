use std::time::Duration;

use satrin_core::{
    datahub::kafka::{KafkaConfig, KafkaConsumer},
    schema::user::activity::RawUserActivityEvent,
};
use tokio::task::JoinHandle;

use crate::{config::Config, utils::get_clickhouse};

pub struct UserActivityConsumer;

impl UserActivityConsumer {
    pub fn run() -> anyhow::Result<JoinHandle<()>> {
        let config = Config::get();
        let mut consumer = KafkaConsumer::builder(
            &KafkaConfig::confluent(
                config.kafka_bootstrap_servers.clone(),
                config.kafka_api_key.clone(),
                config.kafka_api_secret.clone(),
            ),
            config.kafka_group_id.clone(),
        )
        .subscribe::<RawUserActivityEvent>()?
        .into_channel(1024);

        let mut tick = tokio::time::interval(Duration::from_secs(1));
        let mut buffer = Vec::with_capacity(1024);
        Ok(tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    Some(message) = consumer.recv() => {
                        buffer.push(message);
                    }
                    _ = tick.tick() => {
                        let clickhouse = get_clickhouse().await;
                        match clickhouse.insert_user_activities(&buffer, None).await {
                            Ok(inserted) => {
                                if inserted > 0 {
                                    tracing::info!("Persisted {} user activities", inserted);
                                    buffer.clear();
                                }
                            }
                            Err(e) => {
                                tracing::error!("Failed to persist user activity: {}", e);
                            }
                        }
                        tick.reset();
                    }
                }
            }
        }))
    }
}
