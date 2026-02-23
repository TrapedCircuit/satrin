pub mod fill;
pub mod misc;
pub mod order_status;
pub mod raw_book_diff;
use std::str::FromStr;

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::types::BatchableBlock;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HyperBlock<T> {
    pub local_time: chrono::NaiveDateTime,
    pub block_time: chrono::NaiveDateTime,
    pub block_number: u64,

    pub events: Vec<T>,
}

impl<T: DeserializeOwned> FromStr for HyperBlock<T> {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        serde_json::from_str(s).map_err(Into::into)
    }
}

impl<T: Serialize> HyperBlock<T> {
    pub fn to_json_string(&self) -> anyhow::Result<String> {
        serde_json::to_string(self)
            .map_err(|e| anyhow::anyhow!("Failed to serialize HyperBlock: {}", e))
    }
}

impl<T: DeserializeOwned> BatchableBlock for HyperBlock<T> {
    fn batch_from_bytes(data: &mut [u8]) -> (Vec<Self>, usize) {
        let per_block_size = 1024 * 1024;
        let estimated_blocks = data.len() / per_block_size;
        let mut blocks = Vec::with_capacity(estimated_blocks);
        let mut bytes_consumed = 0;

        // Collect all newline positions first using SIMD-accelerated search
        let newline_positions: Vec<usize> = memchr::memchr_iter(b'\n', data).collect();

        let mut start = 0;
        for &newline_pos in &newline_positions {
            if newline_pos > start {
                match simd_json::from_slice::<Self>(&mut data[start..newline_pos]) {
                    Ok(block) => {
                        blocks.push(block);
                    }
                    Err(e) => {
                        tracing::warn!("error parsing block: {}", e);
                    }
                }
            }
            bytes_consumed = newline_pos + 1;
            start = newline_pos + 1;
        }

        (blocks, bytes_consumed)
    }

    fn block_number(&self) -> u64 {
        self.block_number
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use crate::types::block::{order_status::OrderStatusEvent, raw_book_diff::RawBookDiffEvent};

    use super::*;

    #[test]
    fn test_parse_raw_book_diff() {
        let path = "src/types/samples/raw_book_diff.json";
        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = String::new();
        file.read_to_string(&mut buffer).unwrap();
        let book_diff = HyperBlock::<RawBookDiffEvent>::from_str(&buffer).unwrap();

        println!("{:?}", book_diff);
    }

    #[test]
    fn test_parse_order_status() {
        let path = "src/types/samples/order_status.json";
        let mut file = std::fs::File::open(path).unwrap();
        let mut buffer = String::new();
        file.read_to_string(&mut buffer).unwrap();
        let block = HyperBlock::<OrderStatusEvent>::from_str(&buffer).unwrap();

        for event in block.events.iter() {
            let sz = &event.order.sz;
            let orig_sz = &event.order.orig_sz;

            if sz != orig_sz {
                println!("sz: {} != orig_sz: {}", sz, orig_sz);
                println!("event: {:?}", event);
            }
        }
    }

    #[test]
    fn test_parse_time() {
        let time = "2025-09-04T12:07:47.014988520";

        let time = chrono::NaiveDateTime::parse_from_str(time, "%Y-%m-%dT%H:%M:%S%.f").unwrap();
        println!("{:?}", time.and_utc().timestamp_millis());
        // 1756987717336
        // 1756987716070
    }
}
