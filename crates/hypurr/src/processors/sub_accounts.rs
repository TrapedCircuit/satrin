use std::sync::Arc;

use satrin_core::provider::wallet::cache::WalletUserCache;
use tokio_util::sync::CancellationToken;

use crate::{
    parsers::AsyncRx,
    processors::{Processor, ProcessorBuilder},
    types::state::State,
};

pub struct SubAccountsProcessor {
    wallet_user_cache: WalletUserCache,
    rx: AsyncRx<Arc<State>>,
    cancel: CancellationToken,
}

impl Processor for SubAccountsProcessor {
    async fn run(mut self) -> anyhow::Result<()> {
        tracing::info!("Sub accounts processor starting");

        loop {
            tokio::select! {
                state = self.rx.recv() => {
                    let state = match state {
                        Some(state) => state,
                        None => {
                            return Err(anyhow::anyhow!("state channel disconnected"));
                        }
                    };
                    self.handle(&state).await;
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("Sub accounts processor cancelled");
                    return Ok(());
                }
            }
        }
    }

    fn name() -> &'static str {
        "sub_accounts"
    }

    async fn build(builder: &ProcessorBuilder) -> Self {
        let rx = builder.parsers.state.subscribe(Self::name()).await;
        Self::new(builder.wallet_user_cache.clone(), rx, builder.cancel.clone())
    }
}

impl SubAccountsProcessor {
    pub fn new(
        wallet_user_cache: WalletUserCache,
        rx: AsyncRx<Arc<State>>,
        cancel: CancellationToken,
    ) -> Self {
        Self { wallet_user_cache, rx, cancel }
    }

    async fn handle(&self, state: &State) {
        for (user, sub_accounts) in state.sub_account_tracker.user_to_sub_account.iter() {
            let addr = user.to_string().to_lowercase();
            if self.wallet_user_cache.exists_user(&addr).await {
                let sub_addrs = sub_accounts
                    .iter()
                    .map(|sub_account| sub_account.sub_account_user.to_string().to_lowercase())
                    .collect::<Vec<String>>();
                if let Err(e) =
                    self.wallet_user_cache.set_user_sub_accounts(&addr, &sub_addrs).await
                {
                    tracing::error!("Error setting user sub accounts: {}", e);
                }
            }
        }
    }
}
