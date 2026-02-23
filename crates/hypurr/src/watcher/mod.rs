// data_dir
//  - node_fills_by_block | node_order_status_by_block | node_twap_status_by_block
//      - hourly
//          - date(like 20250710)
//              - hour
//  - periodic_abci_states
//      - date(like 20250710)
//          - $block.rmp

use std::{cmp::Ordering, path::Path};
use tokio_util::sync::CancellationToken;

mod dir_group_watcher;
pub use dir_group_watcher::*;
mod dir_watcher;
pub use dir_watcher::*;
mod file_watcher;
pub use file_watcher::*;

#[derive(Debug, Clone, Copy)]
pub enum FileCmp {
    ByNumLike,
    ByIsoTimestamp,
    ByString,
}

impl FileCmp {
    pub fn cmp(&self, lhs: &Path, rhs: &Path) -> Ordering {
        match self {
            FileCmp::ByNumLike => {
                let x = self.ord(lhs);
                let y = self.ord(rhs);

                match (x, y) {
                    (Some(x), Some(y)) => x.cmp(&y),
                    (Some(_), None) => Ordering::Greater,
                    (None, Some(_)) => Ordering::Less,
                    (None, None) => Ordering::Equal,
                }
            }
            FileCmp::ByIsoTimestamp => {
                let x = self.timestamp_ord(lhs);
                let y = self.timestamp_ord(rhs);

                match (x, y) {
                    (Some(x), Some(y)) => x.cmp(&y),
                    (Some(_), None) => Ordering::Greater,
                    (None, Some(_)) => Ordering::Less,
                    (None, None) => Ordering::Equal,
                }
            }
            FileCmp::ByString => {
                let x = lhs.file_name().and_then(|s| s.to_str());
                let y = rhs.file_name().and_then(|s| s.to_str());

                match (x, y) {
                    (Some(x), Some(y)) => x.cmp(y),
                    (Some(_), None) => Ordering::Greater,
                    (None, Some(_)) => Ordering::Less,
                    (None, None) => Ordering::Equal,
                }
            }
        }
    }

    pub fn ord(&self, f: &Path) -> Option<u64> {
        match self {
            FileCmp::ByNumLike => {
                f.file_stem().and_then(|s| s.to_str()).map(|s| s.parse::<u64>().unwrap_or_default())
            }
            _ => None,
        }
    }

    fn timestamp_ord(&self, f: &Path) -> Option<i64> {
        use chrono::DateTime;

        f.file_name()
            .and_then(|s| s.to_str())
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.timestamp())
    }
}

#[derive(Clone)]
pub enum SearchPolicy {
    Recursive(FileCmp),
    NonRecursive(Vec<FileCmp>),
}

enum WatcherError {
    Io(std::io::Error),
    Channel,
}

pub struct Upstream {
    pub abci_state: FileWatcher,
    pub node_fills: DirGroupWatcher,
    pub latest_node_fills: DirWatcher,
    pub order_status: DirWatcher,
    pub order_status_group: DirGroupWatcher,
    pub order_diff: DirWatcher,
    pub latest_misc_event: DirWatcher,
    pub misc_events: DirGroupWatcher,
    pub actions: DirGroupWatcher,
    cancel: CancellationToken,
}

impl Upstream {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        abci_state: FileWatcher,
        node_fills: DirGroupWatcher,
        latest_node_fills: DirWatcher,
        order_status: DirWatcher,
        order_status_group: DirGroupWatcher,
        order_diff: DirWatcher,
        misc_events: DirGroupWatcher,
        latest_misc_event: DirWatcher,
        actions: DirGroupWatcher,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            abci_state,
            node_fills,
            latest_node_fills,
            order_status,
            order_status_group,
            order_diff,
            misc_events,
            latest_misc_event,
            actions,
            cancel,
        }
    }

    /// Run both watchers concurrently
    pub async fn run(self) {
        let abci_state_task = tokio::spawn(async move {
            self.abci_state.run().await;
        });

        let node_fills_task = tokio::spawn(async move {
            self.node_fills.run().await;
        });

        let latest_node_fills_task = tokio::spawn(async move {
            self.latest_node_fills.run().await;
        });

        let order_status_task = tokio::spawn(async move {
            self.order_status.run().await;
        });

        let order_status_group_task = tokio::spawn(async move {
            self.order_status_group.run().await;
        });

        let order_diff_task = tokio::spawn(async move {
            self.order_diff.run().await;
        });

        let misc_events_task = tokio::spawn(async move {
            self.misc_events.run().await;
        });

        let latest_misc_event_task = tokio::spawn(async move {
            self.latest_misc_event.run().await;
        });

        let actions_task = tokio::spawn(async move {
            self.actions.run().await;
        });
        // Use select! to handle cancellation
        tokio::select! {
            _ = self.cancel.cancelled() => {
                tracing::info!("upstream cancelled, aborting watchers");
            }
            _ = abci_state_task => {
                tracing::info!("abci_state task stopped");
            }
            _ = node_fills_task => {
                tracing::info!("node_fills task stopped");
            }
            _ = order_status_task => {
                tracing::info!("order_status task stopped");
            }
            _ = latest_node_fills_task => {
                tracing::info!("latest_node_fills task stopped");
            }
            _ = latest_misc_event_task => {
                tracing::info!("misc_event task stopped");
            }
            _ = order_status_group_task => {
                tracing::info!("order_status_group task stopped");
            }
            _ = order_diff_task => {
                tracing::info!("order_diff task stopped");
            }
            _ = misc_events_task => {
                tracing::info!("misc_events task stopped");
            }
            _ = actions_task => {
                tracing::info!("actions task stopped");
            }
        }

        tracing::info!("upstream stopped");
    }
}

/// last segments should be "yyyymmdd/hour"
pub fn hourly_file_name_to_timestamp(file: &Path) -> i64 {
    // Extract date and hour from path segments
    let mut segments: Vec<&str> = file.iter().filter_map(|component| component.to_str()).collect();

    // We need at least 2 segments: date and hour
    if segments.len() < 2 {
        return 0;
    }

    // Get the last two segments: [..., date, hour]
    let hour_str = segments.pop().unwrap();
    let date_str = segments.pop().unwrap();

    // Parse date (yyyymmdd format)
    if date_str.len() != 8 || !date_str.chars().all(|c| c.is_ascii_digit()) {
        return 0;
    }

    let year: i32 = date_str[0..4].parse().unwrap_or(0);
    let month: u32 = date_str[4..6].parse().unwrap_or(1);
    let day: u32 = date_str[6..8].parse().unwrap_or(1);

    // Parse hour
    let hour: u32 = hour_str.parse().unwrap_or(0);

    // Create UTC timestamp
    use chrono::{TimeZone, Utc, offset::LocalResult};

    match Utc.with_ymd_and_hms(year, month, day, hour, 0, 0) {
        LocalResult::Single(v) => v.timestamp(),
        _ => 0,
    }
}
