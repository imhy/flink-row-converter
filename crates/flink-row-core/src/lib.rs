//! Flink `BinaryRowData` <-> Arrow `RecordBatch` codec.
//!
//! Pure-Rust core with no JNI dependency. Implements the row-page ABI and the
//! Flink 1.20/2.x binary-row layout.

pub mod error;
pub mod page;
pub mod plan;
pub mod schema;

mod decode;
mod encode;

#[cfg(feature = "parquet")]
pub mod parquet_pipeline;

pub use encode::PageBuilder;
pub use error::CodecError;
pub use plan::{FlinkRowCodec, KernelMode};
pub use schema::{Field, FieldType, RowSchema};
