use std::{
    fs::File,
    path::{Path, PathBuf},
    sync::Arc,
};

use tokio::{sync::broadcast, task::JoinHandle};

use crate::{notifier::Notifier, parsers::AsyncRx, types::state::State};

pub struct StateParser {
    abci_state_rx: broadcast::Receiver<PathBuf>,
    notifier: Notifier<Arc<State>>,
}

impl StateParser {
    pub fn new(abci_state_rx: broadcast::Receiver<PathBuf>) -> Self {
        Self { abci_state_rx, notifier: Notifier::new() }
    }

    pub async fn subscribe(&self, name: &'static str) -> AsyncRx<Arc<State>> {
        self.notifier.subscribe_with_capacity(name, 10).await
    }

    async fn process(&mut self, rmp: &Path) -> anyhow::Result<u64> {
        let rmp = rmp.to_path_buf();
        let msg = tokio::task::spawn_blocking(move || {
            // 1. decode rmp
            tracing::info!("decoding {}", rmp.display());
            let now = std::time::Instant::now();
            let file = File::open(&rmp)?;
            let md = file.metadata()?;
            tracing::info!(
                "file last modify: {}",
                chrono::DateTime::<chrono::Utc>::from(md.modified()?)
            );
            let mut cursor = std::io::BufReader::new(file);
            let value: rmpv::Value = rmpv::decode::read_value(&mut cursor)?;
            tracing::info!("decoded in {:?}", now.elapsed());

            // 2. parse state
            tracing::info!("parsing {}", rmp.display());
            let now = std::time::Instant::now();
            let state = State::from_rmpv_value(&value)?;
            tracing::info!("parsed in {:?}", now.elapsed());

            Ok::<_, anyhow::Error>(Arc::new(state))
        })
        .await??;

        // 3. notify async consumers
        self.notifier.notify(&msg).await;

        Ok(msg.context.height)
    }

    pub async fn run(mut self) {
        loop {
            match self.abci_state_rx.recv().await {
                Ok(rmp) => {
                    tracing::info!("processing rmp {}", rmp.display());

                    match self.process(&rmp).await {
                        Ok(height) => {
                            tracing::info!("processed state rmp at height {}", height);
                        }
                        Err(e) => {
                            tracing::error!("error processing state rmp: {e}");
                        }
                    }
                }
                Err(_) => {
                    tracing::error!("channel disconnected");
                    break;
                }
            }
        }
        tracing::info!("state_parser stopped");
    }

    pub async fn start(mut self) -> anyhow::Result<(u64, JoinHandle<()>)> {
        tracing::info!("state parser initializing");

        let path = self.abci_state_rx.recv().await?;
        let height = self.process(&path).await?;

        tracing::info!("state parser initialized");

        Ok((
            height,
            tokio::spawn(async move {
                self.run().await;
            }),
        ))
    }
}
