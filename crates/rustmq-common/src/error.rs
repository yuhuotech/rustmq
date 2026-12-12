use thiserror::Error;

pub type Result<T> = std::result::Result<T, RustMqError>;

#[derive(Debug, Error)]
pub enum RustMqError {
    #[error("configuration error: {0}")]
    Config(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("storage corruption detected: {0}")]
    StorageCorrupt(String),

    #[error("offset out of range: requested {requested}, available [{min_offset}, {max_offset})")]
    OffsetOutOfRange {
        requested: u64,
        min_offset: u64,
        max_offset: u64,
    },

    #[error("record size {size} exceeds maximum allowed {max_size}")]
    RecordTooLarge { size: usize, max_size: usize },

    #[error("key-value store error: {0}")]
    Kv(String),

    #[error("capacity limit reached: {0}")]
    Capacity(String),

    #[error("component is shutting down: {0}")]
    Shutdown(String),

    #[error("protocol error: {0}")]
    Protocol(String),
}
