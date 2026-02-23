use std::{
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
};

use crate::{notifier::Notifier, parsers::AsyncRx, types::BatchableBlock};
use notify::{EventKind, RecursiveMode, Watcher};
use serde::de::DeserializeOwned;
use tokio::{
    io::{AsyncSeekExt, BufReader},
    sync::broadcast,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info_span};

type PathFilter = Box<dyn Fn(&PathBuf) -> bool + Send + Sync + 'static>;

pub struct BlockTailer<T: BatchableBlock> {
    name: String,
    file_rx: broadcast::Receiver<PathBuf>,
    notifier: Notifier<Arc<T>>,
    cancel: CancellationToken,
    initial_height: Option<u64>,
    path_filter: Option<PathFilter>,
}

impl<T: Clone + Send + Sync + 'static + BatchableBlock> BlockTailer<T> {
    pub fn new(
        file_rx: broadcast::Receiver<PathBuf>,
        cancel: CancellationToken,
        name: impl AsRef<str>,
    ) -> Self {
        Self {
            file_rx,
            notifier: Notifier::new(),
            cancel,
            initial_height: None,
            path_filter: None,
            name: name.as_ref().to_string(),
        }
    }

    pub fn with_initial_height(mut self, height: u64) -> Self {
        self.initial_height = Some(height);
        self
    }

    pub fn with_path_filter(mut self, path_filter: PathFilter) -> Self {
        self.path_filter = Some(path_filter);
        self
    }

    pub fn notifier(&self) -> &Notifier<Arc<T>> {
        &self.notifier
    }

    pub async fn subscribe(&self, name: &'static str) -> AsyncRx<Arc<T>> {
        self.notifier.subscribe(name).await
    }

    pub async fn subscribe_with_capacity(
        &self,
        name: &'static str,
        capacity: usize,
    ) -> AsyncRx<Arc<T>> {
        self.notifier.subscribe_with_capacity(name, capacity).await
    }
}

impl<T: Clone + Send + Sync + 'static + DeserializeOwned + BatchableBlock> BlockTailer<T> {
    pub async fn run(self) -> anyhow::Result<()> {
        let BlockTailer { mut file_rx, notifier, cancel, initial_height, path_filter, name } = self;
        let span = info_span!("\x1b[35mtailer\x1b[0m", n = name);

        async move {
            let (tx, rx) = mpsc::channel();
            let mut watcher = notify::recommended_watcher(tx.clone())?;
            let mut event_rx = Self::event_handler(rx);

            let mut cur: Option<(PathBuf, u64)> = None;

            loop {
                tokio::select! {
                    // New file received
                    file_path = file_rx.recv() => {
                        let file_path = file_path?;

                        if let Some(f) = &path_filter
                            && !f(&file_path) {
                                tracing::info!("skip file: {}", file_path.display());
                                continue;
                            }

                        if let Some((ref current_file, _)) = cur {
                            if current_file == &file_path {
                                tracing::warn!("file {} already being processed", file_path.display());
                                continue;
                            }
                            if let Err(e) = watcher.unwatch(current_file) {
                                tracing::warn!("failed to unwatch {}: {}", current_file.display(), e);
                            }
                        }

                        watcher.watch(&file_path, RecursiveMode::NonRecursive)?;

                        match Self::process_file(&file_path, 0, notifier.clone(), initial_height).await {
                            Ok(new_pos) => {
                                tracing::info!("new processed file: {} at position {}", file_path.display(), new_pos);
                                cur = Some((file_path.clone(), new_pos));
                            }
                            Err(e) => tracing::error!("error processing file {}: {}", file_path.display(), e),
                        }
                    }
                    // New event received
                    modified = event_rx.recv() => {
                        let modified = match modified {
                            Some(Some(modified)) => modified,
                            Some(None) => continue,
                            None => break
                        };

                        if let Some((ref current_file, start_pos)) = cur  {
                            if current_file != &modified {
                                tracing::warn!("file changed: {} -> {}", current_file.display(), modified.display());
                                continue;
                            }

                            match Self::process_file(current_file, start_pos, notifier.clone(), initial_height).await {
                                Ok(new_pos) => cur = Some((current_file.clone(), new_pos)),
                                Err(e) => tracing::error!("error processing file {}: {}", current_file.display(), e),
                            }
                        }
                    }
                    _ = cancel.cancelled() => {
                        tracing::warn!("block tailer cancelled");
                        break;
                    }
                }
            }

            Ok(())
        }.instrument(span).await
    }

    pub fn event_handler(
        rx: mpsc::Receiver<Result<notify::Event, notify::Error>>,
    ) -> tokio::sync::mpsc::Receiver<Option<PathBuf>> {
        let (event_tx, event_rx) = tokio::sync::mpsc::channel(1024);
        std::thread::spawn(move || {
            while let Ok(event) = rx.recv() {
                let event = match event {
                    Ok(event) => event,
                    Err(e) => {
                        tracing::error!("error receiving event: {}", e);
                        break;
                    }
                };

                if let EventKind::Modify(_) = event.kind &&
                    let Some(file_path) = event.paths.first()
                {
                    event_tx.blocking_send(Some(file_path.clone())).unwrap();
                }
            }
        });

        event_rx
    }

    async fn skip_to_height(
        file: &mut tokio::fs::File,
        start_pos: u64,
        skip_height: u64,
        file_path: &Path,
        notifier: &Notifier<Arc<T>>,
    ) -> anyhow::Result<u64> {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt};

        const BUFFER_SIZE: usize = 128 * 1024 * 1024;
        let mut reader = BufReader::with_capacity(BUFFER_SIZE, file);

        // Read first line using read_until
        let mut first_line = Vec::new();
        reader.read_until(b'\n', &mut first_line).await?;

        if first_line.is_empty() {
            return Ok(start_pos);
        }

        let first_block = serde_json::from_slice::<T>(&first_line)?;
        let mut pos = start_pos + first_line.len() as u64;

        if skip_height <= first_block.block_number() {
            notifier.notify(&Arc::new(first_block)).await;
            return Ok(pos);
        }

        let skip_count = skip_height - first_block.block_number();
        tracing::info!(
            "Skipping {} blocks ({} -> {}) in {}",
            skip_count,
            first_block.block_number(),
            skip_height,
            file_path.display()
        );

        // Skip lines by counting newlines with memchr
        let mut buffer = vec![0u8; BUFFER_SIZE];
        let mut skipped = 0u64;

        while skipped < skip_count {
            let bytes_read = reader.read(&mut buffer).await?;
            if bytes_read == 0 {
                break;
            }

            for newline_pos in memchr::memchr_iter(b'\n', &buffer[..bytes_read]) {
                skipped += 1;
                if skipped >= skip_count {
                    pos += (newline_pos + 1) as u64;
                    tracing::info!("Skipped {} blocks", skipped);
                    return Ok(pos);
                }
            }

            pos += bytes_read as u64;
        }

        Ok(pos)
    }

    pub async fn process_file(
        file_path: &PathBuf,
        start_pos: u64,
        notifier: Notifier<Arc<T>>,
        initial_height: Option<u64>,
    ) -> anyhow::Result<u64> {
        use tokio::io::AsyncReadExt;

        let mut file = tokio::fs::File::open(file_path).await?;
        let mut current_pos = start_pos;

        // Skip blocks if needed
        if let Some(state_height) = initial_height &&
            start_pos == 0
        {
            current_pos =
                Self::skip_to_height(&mut file, start_pos, state_height, file_path, &notifier)
                    .await?;
        }

        file.seek(std::io::SeekFrom::Start(current_pos)).await?;

        let mut reader = BufReader::with_capacity(256 * 1024 * 1024, file);

        // Batch read buffer configuration
        const CHUNK_SIZE: usize = 128 * 1024 * 1024; // 128MB per read
        const LEFTOVER_CAPACITY: usize = 1024 * 1024; // 1MB for incomplete lines

        let mut buffer = vec![0u8; CHUNK_SIZE];
        let mut leftover = Vec::with_capacity(LEFTOVER_CAPACITY);

        loop {
            let bytes_read = reader.read(&mut buffer).await?;
            if bytes_read == 0 {
                break;
            }

            // Merge leftover data from previous read with new data
            let mut data = if leftover.is_empty() {
                buffer[..bytes_read].to_vec()
            } else {
                leftover.extend_from_slice(&buffer[..bytes_read]);
                std::mem::replace(&mut leftover, Vec::with_capacity(LEFTOVER_CAPACITY))
            };

            // Parse blocks in batch
            let (blocks, bytes_consumed) = T::batch_from_bytes(&mut data);

            // Save incomplete line for next iteration
            if bytes_consumed < data.len() {
                leftover.extend_from_slice(&data[bytes_consumed..]);
            }

            current_pos += bytes_consumed as u64;

            // Notify all parsed blocks
            for block in blocks {
                notifier.notify(&Arc::new(block)).await;
            }
        }

        // Process remaining data at end of file
        if !leftover.is_empty() {
            let (blocks, bytes_consumed) = T::batch_from_bytes(&mut leftover);
            current_pos += bytes_consumed as u64;

            for block in blocks {
                notifier.notify(&Arc::new(block)).await;
            }
        }

        Ok(current_pos)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use satrin_core::tracing::setup_tracing;

    use crate::types::block::{HyperBlock, order_status::OrderStatusEvent};

    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_tailer() {
        dotenv::dotenv().ok();
        setup_tracing();

        let first_file =
            PathBuf::from("/home/ethan/superstack-backend/superstack-hypurr/examples/1");
        let second_file =
            PathBuf::from("/home/ethan/superstack-backend/superstack-hypurr/examples/2");

        let (file_tx, file_rx) = tokio::sync::broadcast::channel(1024);

        let tailer = BlockTailer::<HyperBlock<OrderStatusEvent>>::new(
            file_rx,
            CancellationToken::new(),
            "test",
        );

        let mut rx = tailer.subscribe("noop").await;

        let _tailer_task = tokio::spawn(async move {
            tailer.run().await.unwrap();
        });

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            file_tx.send(first_file).unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
            file_tx.send(second_file).unwrap();

            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });

        while let Some(b) = rx.recv().await {
            tracing::info!("received block: {}", b.block_number);
        }
    }
}
