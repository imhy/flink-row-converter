/*
 * Copyright 2026 Sergey Sokolov
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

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
mod adaptive_dictionary;

#[cfg(feature = "parquet")]
pub mod parquet_pipeline;

pub use encode::PageBuilder;
pub use error::CodecError;
pub use plan::{FlinkRowCodec, KernelMode};
pub use schema::{Field, FieldType, RowSchema};
