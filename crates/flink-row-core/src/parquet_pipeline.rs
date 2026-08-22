//! Stateful Parquet <-> Flink row-page pipeline for the TPC-H lineitem MVP.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{RecordBatch, RecordBatchReader};
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ArrowWriter;

use crate::error::{CodecError, Result};
use crate::page::{self, FNV1A64_OFFSET};
use crate::{FlinkRowCodec, PageBuilder, RowSchema};

pub const READER_BATCH_ROWS: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillStatus {
    PageReady { row_count: usize, used_bytes: usize },
    Eof,
    RowTooLarge { required_bytes: usize },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReaderStats {
    pub rows: u64,
    pub pages: u64,
    pub payload_bytes: u64,
    pub input_batches: u64,
    pub fill_nanos: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriterStats {
    pub rows: u64,
    pub pages: u64,
    pub payload_bytes: u64,
    pub checksum: Option<u64>,
}

pub struct ParquetRowSource {
    reader: ParquetRecordBatchReader,
    codec: FlinkRowCodec,
    descriptor: String,
    current_batch: Option<RecordBatch>,
    next_row: usize,
    exhausted: bool,
    validation: bool,
    checksum: u64,
    stats: ReaderStats,
}

impl ParquetRowSource {
    pub fn open(path: impl AsRef<Path>, validation: bool) -> Result<Self> {
        let path = path.as_ref();
        let file = File::open(path).map_err(|error| {
            CodecError::InvalidState(format!("failed to open {}: {error}", path.display()))
        })?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|error| {
            CodecError::InvalidState(format!(
                "failed to read {} metadata: {error}",
                path.display()
            ))
        })?;
        let schema = RowSchema::from_arrow(builder.schema())?;
        schema.validate_lineitem().map_err(|error| {
            CodecError::UnsupportedSchema(format!("{}: {error}", path.display()))
        })?;
        let descriptor = schema.descriptor();
        let codec = FlinkRowCodec::new(schema)?;
        Ok(Self {
            reader: builder.with_batch_size(READER_BATCH_ROWS).build()?,
            codec,
            descriptor,
            current_batch: None,
            next_row: 0,
            exhausted: false,
            validation,
            checksum: FNV1A64_OFFSET,
            stats: ReaderStats::default(),
        })
    }

    pub fn schema(&self) -> &RowSchema {
        self.codec.schema()
    }

    pub fn schema_descriptor(&self) -> &str {
        &self.descriptor
    }

    pub fn stats(&self) -> &ReaderStats {
        &self.stats
    }

    pub fn fill_page(&mut self, page_buffer: &mut [u8]) -> Result<FillStatus> {
        if self.exhausted && self.current_batch.is_none() {
            return Ok(FillStatus::Eof);
        }
        let started = Instant::now();
        let mut builder = PageBuilder::new(&self.codec, page_buffer)?;

        loop {
            if self.current_batch.is_none() {
                match self.reader.next() {
                    Some(batch) => {
                        let batch = batch?;
                        self.stats.input_batches += 1;
                        if batch.num_rows() == 0 {
                            continue;
                        }
                        self.current_batch = Some(batch);
                        self.next_row = 0;
                    }
                    None => {
                        self.exhausted = true;
                        break;
                    }
                }
            }

            let appended = {
                let batch = self.current_batch.as_ref().expect("batch loaded");
                match builder.append_batch(batch, self.next_row) {
                    Ok(count) => count,
                    Err(CodecError::RowTooLarge { size, .. }) => {
                        self.stats.fill_nanos = self
                            .stats
                            .fill_nanos
                            .saturating_add(started.elapsed().as_nanos() as u64);
                        return Ok(FillStatus::RowTooLarge {
                            required_bytes: size,
                        });
                    }
                    Err(error) => return Err(error),
                }
            };
            self.next_row += appended;
            let batch_rows = self
                .current_batch
                .as_ref()
                .expect("batch loaded")
                .num_rows();
            if self.next_row == batch_rows {
                self.current_batch = None;
                self.next_row = 0;
            }
            if appended == 0 || self.current_batch.is_some() {
                break;
            }
        }

        if builder.row_count() == 0 {
            self.stats.fill_nanos = self
                .stats
                .fill_nanos
                .saturating_add(started.elapsed().as_nanos() as u64);
            if self.exhausted && self.current_batch.is_none() {
                return Ok(FillStatus::Eof);
            }
            return Err(CodecError::InvalidState(
                "source attempted to commit an empty non-EOF page".into(),
            ));
        }

        let built = builder.finish()?;
        let (_, payloads) = page::row_payloads(
            &page_buffer[..built.used_bytes],
            self.codec.fixed_part_bytes(),
            self.codec.schema_fingerprint(),
        )?;
        let payload_bytes = payloads
            .iter()
            .map(|payload| payload.len() as u64)
            .sum::<u64>();
        if self.validation {
            for payload in payloads {
                self.checksum = page::fnv1a64_update(self.checksum, payload);
            }
        }
        self.stats.rows += built.row_count as u64;
        self.stats.pages += 1;
        self.stats.payload_bytes += payload_bytes;
        self.stats.fill_nanos = self
            .stats
            .fill_nanos
            .saturating_add(started.elapsed().as_nanos() as u64);
        Ok(FillStatus::PageReady {
            row_count: built.row_count,
            used_bytes: built.used_bytes,
        })
    }

    pub fn checksum(&self) -> Result<u64> {
        if !self.validation {
            return Err(CodecError::InvalidState(
                "reader checksum requested with validation disabled".into(),
            ));
        }
        if !self.exhausted || self.current_batch.is_some() {
            return Err(CodecError::InvalidState(
                "reader checksum requested before EOF".into(),
            ));
        }
        Ok(self.checksum)
    }
}

pub struct ParquetRowSink {
    writer: Option<ArrowWriter<File>>,
    codec: FlinkRowCodec,
    validation: bool,
    checksum: u64,
    stats: WriterStats,
    first_failure: Option<String>,
}

impl ParquetRowSink {
    pub fn create(path: impl AsRef<Path>, schema: &RowSchema, validation: bool) -> Result<Self> {
        schema.validate_lineitem()?;
        let file = File::create(path)?;
        let writer = ArrowWriter::try_new(file, Arc::new(schema.to_arrow()), None)?;
        Ok(Self {
            writer: Some(writer),
            codec: FlinkRowCodec::new(schema.clone())?,
            validation,
            checksum: FNV1A64_OFFSET,
            stats: WriterStats::default(),
            first_failure: None,
        })
    }

    pub fn write_page(&mut self, page_buffer: &[u8]) -> Result<()> {
        if let Some(failure) = &self.first_failure {
            return Err(CodecError::InvalidState(format!(
                "writer is poisoned by an earlier failure: {failure}"
            )));
        }
        let operation = (|| -> Result<(usize, u64, u64)> {
            let (info, payloads) = page::row_payloads(
                page_buffer,
                self.codec.fixed_part_bytes(),
                self.codec.schema_fingerprint(),
            )?;
            if info.row_count == 0 {
                return Err(CodecError::InvalidPage(
                    "empty pages are not writable".into(),
                ));
            }
            let mut checksum = self.checksum;
            let mut payload_bytes = 0u64;
            for payload in payloads {
                payload_bytes += payload.len() as u64;
                if self.validation {
                    checksum = page::fnv1a64_update(checksum, payload);
                }
            }
            let batch = self.codec.decode_page(page_buffer)?;
            self.writer
                .as_mut()
                .ok_or_else(|| CodecError::InvalidState("writer is already closed".into()))?
                .write(&batch)?;
            Ok((info.row_count, payload_bytes, checksum))
        })();

        match operation {
            Ok((rows, payload_bytes, checksum)) => {
                self.stats.rows += rows as u64;
                self.stats.pages += 1;
                self.stats.payload_bytes += payload_bytes;
                self.checksum = checksum;
                Ok(())
            }
            Err(error) => {
                self.first_failure = Some(error.to_string());
                Err(error)
            }
        }
    }

    pub fn close(mut self) -> Result<WriterStats> {
        let footer_result = self
            .writer
            .take()
            .ok_or_else(|| CodecError::InvalidState("writer is already closed".into()))?
            .close();
        if let Some(failure) = self.first_failure {
            let _ = footer_result;
            return Err(CodecError::InvalidState(format!(
                "writer was poisoned by its first failure: {failure}"
            )));
        }
        footer_result?;
        self.stats.checksum = self.validation.then_some(self.checksum);
        Ok(self.stats)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompareStats {
    pub rows: u64,
    pub left_batches: u64,
    pub right_batches: u64,
}

/// Compare logical row order independently of Parquet row-group and Arrow
/// batch boundaries.
pub fn compare_parquet_files(
    left: impl AsRef<Path>,
    right: impl AsRef<Path>,
) -> Result<CompareStats> {
    let mut left_reader = ParquetRecordBatchReaderBuilder::try_new(File::open(left)?)?.build()?;
    let mut right_reader = ParquetRecordBatchReaderBuilder::try_new(File::open(right)?)?.build()?;
    if left_reader.schema() != right_reader.schema() {
        return Err(CodecError::UnsupportedSchema(format!(
            "Parquet schemas differ: left {:?}, right {:?}",
            left_reader.schema(),
            right_reader.schema()
        )));
    }

    let mut stats = CompareStats::default();
    let mut left_batch: Option<RecordBatch> = None;
    let mut right_batch: Option<RecordBatch> = None;
    let mut left_row = 0usize;
    let mut right_row = 0usize;
    loop {
        if left_batch.is_none() {
            left_batch = left_reader.next().transpose()?;
            left_row = 0;
            if left_batch.is_some() {
                stats.left_batches += 1;
            }
        }
        if right_batch.is_none() {
            right_batch = right_reader.next().transpose()?;
            right_row = 0;
            if right_batch.is_some() {
                stats.right_batches += 1;
            }
        }
        match (&left_batch, &right_batch) {
            (None, None) => break,
            (None, Some(_)) | (Some(_), None) => {
                return Err(CodecError::InvalidState(format!(
                    "Parquet files have different row counts after {} equal rows",
                    stats.rows
                )))
            }
            (Some(left), Some(right)) => {
                let length = (left.num_rows() - left_row).min(right.num_rows() - right_row);
                let left_slice = left.slice(left_row, length);
                let right_slice = right.slice(right_row, length);
                if left_slice != right_slice {
                    return Err(CodecError::InvalidState(format!(
                        "Parquet rows differ at or after logical row {}",
                        stats.rows
                    )));
                }
                stats.rows += length as u64;
                left_row += length;
                right_row += length;
                if left_row == left.num_rows() {
                    left_batch = None;
                }
                if right_row == right.num_rows() {
                    right_batch = None;
                }
            }
        }
    }
    Ok(stats)
}
