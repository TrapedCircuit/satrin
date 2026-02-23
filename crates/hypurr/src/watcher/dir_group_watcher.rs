use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, UNIX_EPOCH},
};
use tokio::sync::broadcast;

use super::{FileCmp, SearchPolicy, WatcherError};

pub struct DirGroupWatcher {
    inner: Inner,
    tx: broadcast::Sender<PathBuf>,
}

#[derive(Clone)]
struct Inner {
    dir: PathBuf,
    watch_interval_secs: u64,
    search_policy: SearchPolicy,
    file_ext: String,
    latest_timestamp: Arc<AtomicU64>,
    last_file_sent: Arc<Mutex<Option<PathBuf>>>,
}

impl Inner {
    fn search_files(&self) -> std::io::Result<Vec<PathBuf>> {
        let latest_timestamp = self.latest_timestamp.load(Ordering::Relaxed);
        let last_file_sent = self.last_file_sent.lock().unwrap().clone();
        let filter = move |path: &PathBuf| {
            // skip if the file is the same as the last file sent
            if let Some(last_file_sent) = &last_file_sent &&
                path == last_file_sent
            {
                return false;
            }

            // else not same file, check if it's newer than the latest timestamp
            if let Some(v) = path
                .metadata()
                .and_then(|v| v.modified())
                .ok()
                .and_then(|v| v.duration_since(UNIX_EPOCH).ok())
                .map(|v| v.as_secs())
            {
                return v > latest_timestamp;
            }

            // should not happen, we skip the file
            false
        };

        match &self.search_policy {
            SearchPolicy::Recursive(file_cmp) => {
                search_recursive(&self.dir, file_cmp, &self.file_ext, filter)
            }
            SearchPolicy::NonRecursive(file_cmp_vec) => {
                search_non_recursive(&self.dir, file_cmp_vec, &self.file_ext, filter)
            }
        }
    }
}

impl DirGroupWatcher {
    pub fn new(
        dir: PathBuf,
        watch_interval_secs: u64,
        search_policy: SearchPolicy,
        file_ext: String,
        channel_capacity: usize,
    ) -> Self {
        let (tx, _) = broadcast::channel(channel_capacity);
        Self {
            inner: Inner {
                dir,
                watch_interval_secs,
                search_policy,
                file_ext,
                latest_timestamp: Arc::new(AtomicU64::new(0)),
                last_file_sent: Arc::new(Mutex::new(None)),
            },
            tx,
        }
    }

    /// Subscribe to file updates
    pub fn subscribe(&self) -> broadcast::Receiver<PathBuf> {
        self.tx.subscribe()
    }

    async fn step(&self) -> Result<(), WatcherError> {
        let inner = self.inner.clone();
        let res = tokio::task::spawn_blocking(move || inner.search_files())
            .await
            .map_err(|_| WatcherError::Channel)?
            .map_err(WatcherError::Io)?;

        if res.is_empty() {
            return Ok(());
        }

        for file in res {
            let timestamp = file
                .metadata()
                .and_then(|v| v.modified())
                .ok()
                .and_then(|v| v.duration_since(UNIX_EPOCH).ok())
                .map(|v| v.as_secs())
                .unwrap_or(0);
            tracing::info!(
                "sending file: {} ({:?})",
                file.display(),
                crate::utils::secs_to_utc(timestamp as i64)
            );
            self.tx.send(file.clone()).map_err(|_| WatcherError::Channel)?;
            self.inner.latest_timestamp.store(timestamp, Ordering::Relaxed);
            *self.inner.last_file_sent.lock().unwrap() = Some(file);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }

        Ok(())
    }

    pub async fn run(self) {
        tracing::info!(
            "dir_watcher start: dir={}, file_ext={}",
            self.inner.dir.display(),
            self.inner.file_ext
        );
        loop {
            match self.step().await {
                Ok(_) => {}
                Err(WatcherError::Io(e)) => {
                    tracing::error!("dir_watcher error: {e}");
                }
                Err(WatcherError::Channel) => {
                    tracing::error!("channel disconnected");
                    break; // exit anyway
                }
            }
            tokio::time::sleep(Duration::from_secs(self.inner.watch_interval_secs)).await;
        }
        tracing::info!("dir_watcher stopped");
    }
}

// apply `file_cmp` under `dir` recursively until newest expected file
fn search_recursive(
    dir: &PathBuf,
    file_cmp: &FileCmp,
    file_ext: &str,
    filter: impl Clone + Fn(&PathBuf) -> bool,
) -> std::io::Result<Vec<PathBuf>> {
    search_with_depth(dir, file_cmp, file_ext, None, 0, filter)
}

fn search_non_recursive(
    dir: &PathBuf,
    file_cmp: &Vec<FileCmp>,
    file_ext: &str,
    filter: impl Clone + Fn(&PathBuf) -> bool,
) -> std::io::Result<Vec<PathBuf>> {
    if file_cmp.is_empty() {
        return Ok(vec![]);
    }

    search_with_depth(dir, &file_cmp[0], file_ext, Some(file_cmp), 0, filter)
}

fn search_with_depth(
    dir: &PathBuf,
    file_cmp: &FileCmp,
    file_ext: &str,
    file_cmp_vec: Option<&Vec<FileCmp>>,
    current_depth: usize,
    filter: impl Clone + Fn(&PathBuf) -> bool,
) -> std::io::Result<Vec<PathBuf>> {
    // Check depth limit for non-recursive search
    if let Some(cmp_vec) = file_cmp_vec &&
        current_depth >= cmp_vec.len()
    {
        return Ok(vec![]);
    }

    // Use the appropriate FileCmp for current depth
    let current_cmp =
        if let Some(cmp_vec) = file_cmp_vec { &cmp_vec[current_depth] } else { file_cmp };

    // Read the directory
    let entries = fs::read_dir(dir)?;

    // Collect all directories and files
    let mut subdirs = Vec::new();
    let mut files_with_ext = Vec::new();

    for entry in entries {
        let path = entry?.path();

        if path.is_dir() {
            subdirs.push(path);
        } else if path.is_file() {
            // Check if file has the expected extension
            let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
            if ext == file_ext && filter(&path) {
                files_with_ext.push(path);
            }
        }
    }

    // If we found files with the target extension in this directory,
    // sort by yyyymmddhh format (date + hour)
    if !files_with_ext.is_empty() {
        files_with_ext.sort_by(|a, b| current_cmp.cmp(a, b));
        return Ok(files_with_ext);
    }

    // If no files found, recursively search in subdirectories
    if !subdirs.is_empty() {
        subdirs.sort_by(|a, b| current_cmp.cmp(a, b));

        for subdir in subdirs.iter() {
            let files = search_with_depth(
                subdir,
                file_cmp,
                file_ext,
                file_cmp_vec,
                current_depth + 1,
                filter.clone(),
            )?;
            files_with_ext.extend(files);
        }
    }

    Ok(files_with_ext)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_search_recursive() {
        let dir = PathBuf::from("../../hl/data/periodic_abci_states");
        let file_cmp = FileCmp::ByNumLike;
        let file_ext = "rmp";
        let dir_watcher = DirGroupWatcher::new(
            dir,
            1,
            SearchPolicy::Recursive(file_cmp),
            file_ext.to_string(),
            10,
        );
        let result = dir_watcher.inner.search_files();
        assert!(result.is_ok());
        let opt = result.unwrap();
        println!("{:?}", opt);
    }

    #[test]
    fn test_search_non_recursive() {
        let dir = PathBuf::from("/hl-home/hl/data/node_fills_by_block/hourly/");
        let file_cmp = vec![FileCmp::ByNumLike; 2];
        let file_ext = "";
        let dir_watcher = DirGroupWatcher::new(
            dir,
            1,
            SearchPolicy::NonRecursive(file_cmp),
            file_ext.to_string(),
            10,
        );
        let result = dir_watcher.inner.search_files();
        assert!(result.is_ok());
        let opt = result.unwrap();
        println!("{:?}", opt);
    }

    #[test]
    fn test_search_three_level_timestamp_structure() {
        use std::fs;
        use tempfile::TempDir;

        // Create a temporary directory structure
        let temp_dir = TempDir::new().unwrap();
        let base_path = temp_dir.path();

        // Create structure:
        // base/
        //   2025-11-30T10:05:25Z/
        //     20251201/
        //       814280000
        //       814290000
        //     20251202/
        //       814300000
        //   2025-11-30T11:05:25Z/
        //     20251203/
        //       814310000

        let timestamp1 = base_path.join("2025-11-30T10:05:25Z");
        let timestamp2 = base_path.join("2025-11-30T11:05:25Z");

        let date1 = timestamp1.join("20251201");
        let date2 = timestamp1.join("20251202");
        let date3 = timestamp2.join("20251203");

        fs::create_dir_all(&date1).unwrap();
        fs::create_dir_all(&date2).unwrap();
        fs::create_dir_all(&date3).unwrap();

        // Create files (no extension)
        fs::write(date1.join("814280000"), "block1").unwrap();
        fs::write(date1.join("814290000"), "block2").unwrap();
        fs::write(date2.join("814300000"), "block3").unwrap();
        fs::write(date3.join("814310000"), "block4").unwrap();

        // Create watcher with three-level comparison:
        // Level 1: ISO timestamp
        // Level 2: Numeric date
        // Level 3: Numeric block number
        let file_cmp = vec![FileCmp::ByIsoTimestamp, FileCmp::ByNumLike, FileCmp::ByNumLike];
        let dir_watcher = DirGroupWatcher::new(
            base_path.to_path_buf(),
            1,
            SearchPolicy::NonRecursive(file_cmp),
            String::new(), // empty string for files without extension
            10,
        );

        let result = dir_watcher.inner.search_files();
        assert!(result.is_ok(), "Search should succeed");

        let files = result.unwrap();
        println!("Found files: {:?}", files);

        // Should find all 4 files
        assert_eq!(files.len(), 4, "Should find 4 files");

        // Files should be sorted by timestamp -> date -> block number
        assert!(files[0].ends_with("814280000"));
        assert!(files[1].ends_with("814290000"));
        assert!(files[2].ends_with("814300000"));
        assert!(files[3].ends_with("814310000"));
    }
}
