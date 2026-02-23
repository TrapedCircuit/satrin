#[derive(Debug, thiserror::Error)]
pub enum EmbeddedStoreError {
    #[error("Bincode Serialize/Deserialize Error: {0}")]
    BincodeSerDeserError(#[from] bincode::Error),

    #[error("RocksDB Error: {0}")]
    RocksDBError(#[from] rocksdb::Error),
}
