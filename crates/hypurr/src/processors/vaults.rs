use std::sync::Arc;

use crate::{
    parsers::AsyncRx,
    processors::{Processor, ProcessorBuilder},
    types::state::State,
    utils::get_postgres,
};
use satrin_core::{
    provider::wallet::cache::WalletUserCache, schema::network::hyperliquid::HyperCore,
    types::vault::Vault,
};
use tokio_util::sync::CancellationToken;

pub struct VaultsProcessor {
    rx: AsyncRx<Arc<State>>,
    cancel: CancellationToken,
    wallet_user_cache: WalletUserCache,
}

impl Processor for VaultsProcessor {
    async fn run(mut self) -> anyhow::Result<()> {
        tracing::info!("Vaults processor starting");

        loop {
            tokio::select! {
                state = self.rx.recv() => {
                    let state = match state {
                        Some(state) => state,
                        None => {
                            return Err(anyhow::anyhow!("state channel disconnected"));
                        }
                    };
                    let vaults = match Self::handle(state).await {
                        Ok(vaults) => vaults,
                        Err(e) => {
                            tracing::error!("Error processing vaults: {}", e);
                            continue;
                        }
                    };

                    // TODO(Ethan): just for testing, remove later
                    for vault in vaults.iter() {
                        self.wallet_user_cache.cache().insert(vault.vault_address().to_lowercase(), true);
                    }

                    tokio::spawn(async move {
                        let pg = get_postgres().await;
                        if let Err(e) = pg.query().upsert_vaults(&vaults.iter().map(|v| v.into()).collect::<Vec<_>>(), None).await {
                            tracing::error!("Error upserting vaults: {}", e);
                        }
                    });
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("Vaults processor cancelled");
                    return Ok(());
                }
            }
        }
    }

    fn name() -> &'static str {
        "vaults"
    }

    async fn build(builder: &ProcessorBuilder) -> Self {
        let rx = builder.parsers.state.subscribe(Self::name()).await;
        Self::new(rx, builder.cancel.clone(), builder.wallet_user_cache.clone())
    }
}

impl VaultsProcessor {
    pub fn new(
        rx: AsyncRx<Arc<State>>,
        cancel: CancellationToken,
        wallet_user_cache: WalletUserCache,
    ) -> Self {
        Self { rx, cancel, wallet_user_cache }
    }

    async fn handle(state: Arc<State>) -> anyhow::Result<Vec<HLVault>> {
        let mut hl_vaults = Vec::new();
        let vaults = &state.vaults;

        for (address, vault) in vaults.iter() {
            let hl_vault = HLVault {
                name: vault.name.clone(),
                description: vault.description.clone(),
                leader: vault.leader.to_string().to_lowercase(),
                vault_address: address.to_string().to_lowercase(),
                create_time: vault.create_time.and_utc().timestamp_millis() as u64,
                additional_info: serde_json::Value::Null,
            };

            hl_vaults.push(hl_vault);
        }

        Ok(hl_vaults)
    }
}

pub struct HLVault {
    pub name: String,
    pub description: String,
    pub leader: String,
    pub vault_address: String,
    pub create_time: u64,
    pub additional_info: serde_json::Value,
}

impl Vault for HLVault {
    type Network = HyperCore;

    fn network(&self) -> Self::Network {
        HyperCore
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn leader(&self) -> &str {
        &self.leader
    }

    fn vault_address(&self) -> &str {
        &self.vault_address
    }

    fn additional_info(&self) -> &serde_json::Value {
        &self.additional_info
    }

    fn create_time(&self) -> u64 {
        self.create_time
    }
}
