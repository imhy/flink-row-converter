use thiserror::Error;

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("invalid page: {0}")]
    InvalidPage(String),
    #[error("invalid row at index {row}: {reason}")]
    InvalidRow { row: usize, reason: String },
    #[error("unsupported schema: {0}")]
    UnsupportedSchema(String),
    #[error("row of {size} bytes does not fit page of {capacity} bytes")]
    RowTooLarge { size: usize, capacity: usize },
    #[error("schema fingerprint mismatch: page {page:#x}, codec {codec:#x}")]
    FingerprintMismatch { page: u64, codec: u64 },
    #[error("arrow error: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[cfg(feature = "parquet")]
    #[error("parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error("invalid state: {0}")]
    InvalidState(String),
}

pub type Result<T> = std::result::Result<T, CodecError>;
