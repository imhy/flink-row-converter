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
