use std::sync::Arc;

use crate::types::block::HyperBlock;

pub struct BlockCache<T> {
    buffer: Vec<Option<Arc<HyperBlock<T>>>>,
    buffer_size: usize,
}

impl<T> BlockCache<T> {
    pub fn with_rbuffer(buffer_size: usize) -> Self {
        let mut buffer = Vec::with_capacity(buffer_size);
        for _ in 0..buffer_size {
            buffer.push(None);
        }
        Self { buffer, buffer_size }
    }

    pub fn insert(&mut self, block: Arc<HyperBlock<T>>) {
        let index = (block.block_number as usize) % self.buffer_size;
        self.buffer[index] = Some(block);
    }

    pub fn get(&self, block_number: u64) -> Option<&Arc<HyperBlock<T>>> {
        let index = (block_number as usize) % self.buffer_size;
        self.buffer[index].as_ref().filter(|block| block.block_number == block_number)
    }

    pub fn contains(&self, block_number: u64) -> bool {
        self.get(block_number).is_some()
    }

    pub fn clear(&mut self) {
        for slot in &mut self.buffer {
            *slot = None;
        }
    }

    pub fn capacity(&self) -> usize {
        self.buffer_size
    }

    pub fn len(&self) -> usize {
        self.buffer.iter().filter(|slot| slot.is_some()).count()
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.iter().all(|slot| slot.is_none())
    }

    pub fn cached_block_numbers(&self) -> Vec<u64> {
        self.buffer
            .iter()
            .filter_map(|slot| slot.as_ref().map(|block| block.block_number))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDateTime;

    // Create a test HyperBlock
    fn create_test_block(block_number: u64) -> Arc<HyperBlock<String>> {
        let test_time = NaiveDateTime::parse_from_str("2023-01-01T00:00:00", "%Y-%m-%dT%H:%M:%S")
            .expect("Failed to parse test time");
        Arc::new(HyperBlock {
            local_time: test_time,
            block_time: test_time,
            block_number,
            events: vec![format!("test_event_{}", block_number)],
        })
    }

    #[test]
    fn test_insert_and_get() {
        let mut cache = BlockCache::with_rbuffer(3);
        // Insert some blocks
        cache.insert(create_test_block(1));
        cache.insert(create_test_block(2));
        cache.insert(create_test_block(3));

        // Verify we can retrieve them correctly
        assert!(cache.get(1).is_some());
        assert!(cache.get(2).is_some());
        assert!(cache.get(3).is_some());
        assert_eq!(cache.get(1).unwrap().block_number, 1);
        assert_eq!(cache.get(2).unwrap().block_number, 2);
        assert_eq!(cache.get(3).unwrap().block_number, 3);
    }

    #[test]
    fn test_circular_buffer_behavior() {
        let mut cache = BlockCache::with_rbuffer(3);

        // Insert blocks 1, 2, 3
        cache.insert(create_test_block(1));
        cache.insert(create_test_block(2));
        cache.insert(create_test_block(3));

        // Insert block 4, should overwrite block 1's position (4 % 3 = 1, 1 % 3 = 1)
        cache.insert(create_test_block(4));

        // Block 1 should be overwritten, block 4 should exist
        assert!(cache.get(1).is_none());
        assert!(cache.get(4).is_some());
        assert_eq!(cache.get(4).unwrap().block_number, 4);

        // Blocks 2 and 3 should still exist
        assert!(cache.get(2).is_some());
        assert!(cache.get(3).is_some());
    }

    #[test]
    fn test_contains() {
        let mut cache = BlockCache::with_rbuffer(3);
        cache.insert(create_test_block(1));

        assert!(cache.contains(1));
        assert!(!cache.contains(2));
    }

    #[test]
    fn test_clear() {
        let mut cache = BlockCache::with_rbuffer(3);
        cache.insert(create_test_block(1));
        cache.insert(create_test_block(2));

        assert_eq!(cache.len(), 2);
        assert!(!cache.is_empty());

        cache.clear();

        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());
        assert!(!cache.contains(1));
        assert!(!cache.contains(2));
    }

    #[test]
    fn test_capacity_and_len() {
        let mut cache = BlockCache::with_rbuffer(5);

        assert_eq!(cache.capacity(), 5);
        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());

        cache.insert(create_test_block(1));
        cache.insert(create_test_block(2));

        assert_eq!(cache.capacity(), 5);
        assert_eq!(cache.len(), 2);
        assert!(!cache.is_empty());
    }

    #[test]
    fn test_cached_block_numbers() {
        let mut cache = BlockCache::with_rbuffer(3);
        cache.insert(create_test_block(1));
        cache.insert(create_test_block(3));
        cache.insert(create_test_block(5));

        let mut block_numbers = cache.cached_block_numbers();
        block_numbers.sort();

        assert_eq!(block_numbers, vec![1, 3, 5]);
    }

    #[test]
    fn test_modular_indexing() {
        let mut cache = BlockCache::with_rbuffer(3);

        // Test different block_numbers mapping to the same index
        cache.insert(create_test_block(0)); // 0 % 3 = 0
        cache.insert(create_test_block(3)); // 3 % 3 = 0, should overwrite block 0

        assert!(!cache.contains(0)); // block 0 should be overwritten
        assert!(cache.contains(3)); // block 3 should exist
        assert_eq!(cache.len(), 1);

        // Insert more to test overwrite behavior
        cache.insert(create_test_block(6)); // 6 % 3 = 0, should overwrite block 3
        assert!(!cache.contains(3)); // block 3 should be overwritten
        assert!(cache.contains(6)); // block 6 should exist
    }
}
