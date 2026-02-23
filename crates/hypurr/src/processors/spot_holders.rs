use std::{collections::HashMap, sync::Arc};

use anyhow::Result;
use bigdecimal::{BigDecimal, FromPrimitive};
use satrin_core::{
    provider::hyperliquid::info::response::SpotToken,
    schema::{network::hyperliquid::HyperCore, position::RawPosition},
    types::position::Position,
};
use tokio_util::sync::CancellationToken;

use crate::{
    cache::spot_token_map::SpotTokenMap,
    parsers::AsyncRx,
    processors::{Processor, ProcessorBuilder},
    types::state::State,
    utils::get_postgres,
};

const CHUNK_SIZE: usize = 5000;

/// Spot position for a user holding a token
pub struct SpotPosition {
    pub token_address: String,
    pub user_address: String,
    pub size: BigDecimal,
    pub entry_px: BigDecimal,
    pub updated_at: i64,
}

impl Position for SpotPosition {
    type Network = HyperCore;
    type TokenID = String;

    fn network(&self) -> Self::Network {
        HyperCore
    }

    fn token_id(&self) -> Self::TokenID {
        self.token_address.clone()
    }

    fn user(&self) -> &str {
        &self.user_address
    }

    fn size(&self) -> BigDecimal {
        self.size.clone()
    }

    fn entry_px(&self) -> BigDecimal {
        self.entry_px.clone()
    }

    fn updated_at(&self) -> i64 {
        self.updated_at
    }
}

pub struct SpotHoldersProcessor {
    rx: AsyncRx<Arc<State>>,
    cancel: CancellationToken,
}

struct UserSpotBalance {
    balance_ui: f64,
    entry_px: f64,
}

struct AggregatedSpot {
    token_info: SpotToken,
    users: HashMap<String, UserSpotBalance>, // user_address -> balance info
}

impl Processor for SpotHoldersProcessor {
    async fn run(mut self) -> anyhow::Result<()> {
        tracing::info!("spot holders processor started");
        loop {
            tokio::select! {
                state = self.rx.recv() => {
                    let state = match state {
                        Some(state) => state,
                        None => {
                            return Err(anyhow::anyhow!("state channel disconnected"));
                        }
                    };
                    tracing::info!("processing state at height {}", state.context.height);
                    if let Err(e) = self.process_state(state).await {
                        tracing::error!("Error processing state: {}", e);
                    }
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("spot holders processor cancelled");
                    return Ok(());
                }
            }
        }
    }

    fn name() -> &'static str {
        "spot_holders"
    }

    async fn build(builder: &ProcessorBuilder) -> Self {
        let rx = builder.parsers.state.subscribe(Self::name()).await;
        Self::new(rx, builder.cancel.clone())
    }
}

impl SpotHoldersProcessor {
    pub fn new(rx: AsyncRx<Arc<State>>, cancel: CancellationToken) -> Self {
        Self { rx, cancel }
    }

    async fn aggregate_by_token(
        token_map: &HashMap<usize, SpotToken>,
        state: &State,
    ) -> HashMap<String, AggregatedSpot> {
        let mut aggregated_spots = HashMap::new();
        let mut not_found = std::collections::HashSet::new();
        for (user, user_state) in state.user_states.iter() {
            for spot in user_state.spots.iter() {
                let token_idx = spot.token_id as usize;
                let spot_info = match token_map.get(&token_idx) {
                    Some(token_info) => token_info,
                    _ => {
                        not_found.insert(token_idx);
                        continue; // should not happen
                    }
                };

                let token_address = spot_info.token_id.clone();
                let balance_ui = spot.ui_amount(spot_info.wei_decimals);
                let entry_px = spot.entry_ui_amount() / balance_ui;

                let entry = aggregated_spots.entry(token_address).or_insert(AggregatedSpot {
                    token_info: spot_info.clone(),
                    users: HashMap::new(),
                });
                // we must use lowercase here coz node_fills submits all in lowercase!
                entry.users.insert(
                    user.to_string().to_lowercase(),
                    UserSpotBalance { balance_ui, entry_px },
                );
            }
        }
        tracing::info!("not found: {:?}", not_found);
        aggregated_spots
    }

    /// Convert aggregated spots to RawPosition and upsert to database
    async fn persist_positions(aggregated_spots: HashMap<String, AggregatedSpot>) -> Result<()> {
        let mut total_inserted = 0;
        for (token_addr, aggregated_spot) in aggregated_spots {
            // persist positions for each token in parallel
            let result = async move {
                let positions: Vec<RawPosition> = aggregated_spot
                    .users
                    .into_iter()
                    .map(|(user_addr, user_balance)| {
                        let spot_position = SpotPosition {
                            token_address: token_addr.clone(),
                            user_address: user_addr,
                            size: BigDecimal::from_f64(user_balance.balance_ui).unwrap_or_default(),
                            entry_px: BigDecimal::from_f64(user_balance.entry_px)
                                .unwrap_or_default(),
                            updated_at: chrono::Utc::now().timestamp_millis(),
                        };
                        RawPosition::from(&spot_position)
                    })
                    .collect();

                let pg = get_postgres().await;
                if let Err(e) = pg.query().upsert_positions(&positions, Some(CHUNK_SIZE)).await {
                    return Err(anyhow::anyhow!(
                        "Database error for token {}({}): {}",
                        aggregated_spot.token_info.name,
                        token_addr,
                        e
                    ));
                }

                tracing::info!(
                    "Successfully persisted {} positions for token {}({})",
                    positions.len(),
                    aggregated_spot.token_info.name,
                    token_addr
                );

                Ok::<_, anyhow::Error>(positions.len())
            }
            .await;

            match result {
                Ok(len) => total_inserted += len,
                Err(e) => {
                    tracing::error!("Error persisting positions: {}", e);
                    continue;
                }
            }
        }

        // Wait for all tasks to complete
        tracing::info!("Successfully persisted {} positions", total_inserted);
        Ok(())
    }

    async fn process_state(&self, state: Arc<State>) -> Result<()> {
        let token_map = &SpotTokenMap::fetch_by_global_ctxs().await.by_token_idx;
        let aggregated_spots = Self::aggregate_by_token(token_map, &state).await;
        Self::persist_positions(aggregated_spots).await?;

        Ok(())
    }
}
