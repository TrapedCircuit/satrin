use core::marker::Sized;

use crate::{
    parsers::Parsers,
    processors::{
        books::BooksProcessor, leaderboard::LeaderboardProcessor,
        liquidation::LiquidationProcessor, misc_events::MiscEventProcessor,
        node_fills::NodeFillsProcessor, portfolio::PortfolioProcessor,
        position_leverage::PositionLeverageProcessor, spot_holders::SpotHoldersProcessor,
        sub_accounts::SubAccountsProcessor, vaults::VaultsProcessor,
    },
};
use satrin_core::{
    datahub::{clickhouse::ClickHouseClient, postgres::PostgresClient, redis::RedisClient},
    provider::wallet::cache::WalletUserCache,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info_span};

pub mod books;
pub mod common;
pub mod leaderboard;
pub mod liquidation;
pub mod misc_events;
pub mod node_fills;
pub mod portfolio;
pub mod position_leverage;
pub mod spot_holders;
pub mod sub_accounts;
pub mod vaults;

pub struct Processors {
    pub processors: Vec<AnyProcessor>,
    cancel: CancellationToken,
}

impl Processors {
    pub fn builder(
        parsers: Parsers,
        redis_client: RedisClient,
        db: PostgresClient,
        clickhouse_client: ClickHouseClient,
        wallet_user_cache: WalletUserCache,
        cancel: CancellationToken,
    ) -> ProcessorBuilder {
        ProcessorBuilder {
            parsers,
            redis_client,
            db,
            clickhouse_client,
            wallet_user_cache,
            cancel,
            processors: Vec::new(),
        }
    }

    pub async fn run(self) {
        tracing::info!("Starting {} processors", self.processors.len());

        // Create a JoinSet to manage all processor tasks
        let mut task_set = tokio::task::JoinSet::new();

        // Channel to monitor books processor status
        let (books_tx, mut books_rx) = tokio::sync::mpsc::channel::<Result<(), String>>(1);
        let mut books_tx_opt = Some(books_tx);

        // Spawn all processor tasks with proper async handling
        for processor in self.processors {
            let name = processor.name();
            if name == "books" {
                // Spawn a dedicated thread with its own runtime for books processor
                let cancel = self.cancel.clone();
                let books_tx = books_tx_opt.take().expect("Books processor already spawned");

                std::thread::Builder::new()
                    .name("books-processor".to_string())
                    .spawn(move || {
                        // Create dedicated runtime for books processor
                        let rt = tokio::runtime::Builder::new_multi_thread()
                            .worker_threads(2)
                            .enable_all()
                            .build()
                            .expect("Failed to create runtime for books processor");

                        let result = rt.block_on(
                            async move {
                                tracing::info!("Books processor started on dedicated thread");

                                // Monitor cancellation in parallel with processor
                                tokio::select! {
                                    result = processor.run() => result,
                                    _ = cancel.cancelled() => {
                                        tracing::info!("Books processor cancelled");
                                        Ok(())
                                    }
                                }
                            }
                            .instrument(info_span!("\x1b[34mproc\x1b[0m", n = "books")),
                        );

                        // Send result back to main task
                        let _ = books_tx.blocking_send(result.map_err(|e| e.to_string()));
                        tracing::info!("Books processor thread exiting");
                    })
                    .expect("Failed to spawn books processor thread");

                tracing::info!("Books processor spawned on dedicated thread");
            } else {
                task_set.spawn(
                    async move { processor.run().await }
                        .instrument(info_span!("\x1b[34mproc\x1b[0m", n = name)),
                );
            }
        }

        // Wait for either cancellation, any processor to complete/fail, or books processor status
        tokio::select! {
            _ = self.cancel.cancelled() => {
                tracing::info!("Processors cancelled, aborting all tasks");
            }
            Some(result) = task_set.join_next() => {
                tracing::error!("Processor task failed: {:?}", result);
            }
            Some(result) = books_rx.recv() => {
                if let Err(e) = result {
                    tracing::error!("Books processor failed: {}", e);
                } else {
                    tracing::info!("Books processor completed unexpectedly");
                }
            }
        }

        task_set.abort_all();

        while let Some(result) = task_set.join_next().await {
            if let Err(e) = result {
                // This is expected for aborted tasks
                if !e.is_cancelled() {
                    tracing::error!("Processor task error during shutdown: {}", e);
                }
            }
        }

        tracing::info!("All processors stopped");
    }
}

pub trait Processor: Send {
    fn run(self) -> impl std::future::Future<Output = anyhow::Result<()>> + Send
    where
        Self: Sized;

    fn name() -> &'static str
    where
        Self: Sized;

    fn build(builder: &ProcessorBuilder) -> impl std::future::Future<Output = Self>
    where
        Self: Sized;
}

pub struct ProcessorBuilder {
    pub parsers: Parsers,
    pub redis_client: RedisClient,
    pub db: PostgresClient,
    pub clickhouse_client: ClickHouseClient,
    pub wallet_user_cache: WalletUserCache,
    pub cancel: CancellationToken,
    pub processors: Vec<&'static str>,
}

impl ProcessorBuilder {
    pub fn with_processor(mut self, processor: &'static str) -> Self {
        self.processors.push(processor);
        self
    }

    pub fn with_processors(mut self, processors: &[&'static str]) -> Self {
        self.processors.extend(processors);
        self
    }

    pub fn enable_all(mut self) -> Self {
        self.processors.extend(vec![
            "leaderboard",
            "spot_holders",
            "books",
            "liquidation",
            "node_fills",
            "portfolio",
            "position_leverage",
            "misc_events",
            "vaults",
            "sub_accounts",
        ]);
        self
    }

    pub async fn build(self) -> (Processors, Parsers) {
        let mut built_processors = Vec::new();

        for processor_name in &self.processors {
            let processor = AnyProcessor::build(processor_name, &self).await;
            built_processors.push(processor);
        }

        (Processors { processors: built_processors, cancel: self.cancel }, self.parsers)
    }
}

pub enum AnyProcessor {
    Leaderboard(LeaderboardProcessor),
    SpotHolders(SpotHoldersProcessor),
    Books(BooksProcessor),
    Liquidation(LiquidationProcessor),
    NodeFills(NodeFillsProcessor),
    Portfolio(PortfolioProcessor),
    MiscEventProcessor(MiscEventProcessor),
    PositionLeverageProcessor(PositionLeverageProcessor),
    VaultsProcessor(VaultsProcessor),
    SubAccountsProcessor(SubAccountsProcessor),
}

impl AnyProcessor {
    pub async fn build(name: &'static str, builder: &ProcessorBuilder) -> Self {
        match name {
            "leaderboard" => AnyProcessor::Leaderboard(LeaderboardProcessor::build(builder).await),
            "spot_holders" => AnyProcessor::SpotHolders(SpotHoldersProcessor::build(builder).await),
            "books" => AnyProcessor::Books(BooksProcessor::build(builder).await),
            "liquidation" => AnyProcessor::Liquidation(LiquidationProcessor::build(builder).await),
            "node_fills" => AnyProcessor::NodeFills(NodeFillsProcessor::build(builder).await),
            "portfolio" => AnyProcessor::Portfolio(PortfolioProcessor::build(builder).await),
            "misc_events" => {
                AnyProcessor::MiscEventProcessor(MiscEventProcessor::build(builder).await)
            }
            "position_leverage" => AnyProcessor::PositionLeverageProcessor(
                PositionLeverageProcessor::build(builder).await,
            ),
            "vaults" => AnyProcessor::VaultsProcessor(VaultsProcessor::build(builder).await),
            "sub_accounts" => {
                AnyProcessor::SubAccountsProcessor(SubAccountsProcessor::build(builder).await)
            }
            _ => panic!("Unknown processor name: {}", name),
        }
    }

    pub async fn run(self) -> anyhow::Result<()> {
        let _name = self.name();

        let result = match self {
            AnyProcessor::Leaderboard(processor) => processor.run().await,
            AnyProcessor::SpotHolders(processor) => processor.run().await,
            AnyProcessor::Books(processor) => processor.run().await,
            AnyProcessor::Liquidation(processor) => processor.run().await,
            AnyProcessor::NodeFills(processor) => processor.run().await,
            AnyProcessor::Portfolio(processor) => processor.run().await,
            AnyProcessor::MiscEventProcessor(processor) => processor.run().await,
            AnyProcessor::PositionLeverageProcessor(processor) => processor.run().await,
            AnyProcessor::VaultsProcessor(processor) => processor.run().await,
            AnyProcessor::SubAccountsProcessor(processor) => processor.run().await,
        };

        result
    }

    pub fn name(&self) -> &'static str {
        match self {
            AnyProcessor::Leaderboard(_) => LeaderboardProcessor::name(),
            AnyProcessor::SpotHolders(_) => SpotHoldersProcessor::name(),
            AnyProcessor::Books(_) => BooksProcessor::name(),
            AnyProcessor::Liquidation(_) => LiquidationProcessor::name(),
            AnyProcessor::NodeFills(_) => NodeFillsProcessor::name(),
            AnyProcessor::Portfolio(_) => PortfolioProcessor::name(),
            AnyProcessor::MiscEventProcessor(_) => MiscEventProcessor::name(),
            AnyProcessor::PositionLeverageProcessor(_) => PositionLeverageProcessor::name(),
            AnyProcessor::VaultsProcessor(_) => VaultsProcessor::name(),
            AnyProcessor::SubAccountsProcessor(_) => SubAccountsProcessor::name(),
        }
    }
}
