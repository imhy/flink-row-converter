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

//! Stateful Parquet <-> Flink row-page pipeline for the TPC-H lineitem MVP.

use std::fs::File;
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{RecordBatch, RecordBatchReader};
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;

use crate::adaptive_dictionary::AdaptiveDictionarySampler;
use crate::encode::PreparedBatch;
use crate::error::{CodecError, Result};
use crate::page::{self, FNV1A64_OFFSET};
use crate::{FlinkRowCodec, KernelMode, PageBuilder, RowSchema};

pub const READER_BATCH_ROWS: usize = 1024;
pub const WRITER_BATCH_ROWS: usize = 1024;
pub const WRITER_MAX_ROW_GROUP_ROWS: usize = 1_048_576;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DictionaryPolicy {
    Default,
    Off,
    Adaptive,
}

impl DictionaryPolicy {
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "default" => Ok(Self::Default),
            "off" => Ok(Self::Off),
            "adaptive" => Ok(Self::Adaptive),
            _ => Err(CodecError::InvalidState(format!(
                "invalid dictionary policy {value:?}; expected default, off, or adaptive"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReaderOptions {
    pub batch_rows: usize,
    pub kernel_mode: KernelMode,
}

impl Default for ReaderOptions {
    fn default() -> Self {
        Self {
            batch_rows: READER_BATCH_ROWS,
            kernel_mode: KernelMode::Auto,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterOptions {
    pub batch_rows: usize,
    pub max_row_group_rows: usize,
    /// Zero disables the estimated encoded-byte flush threshold.
    pub max_row_group_bytes: usize,
    pub dictionary_policy: DictionaryPolicy,
    pub kernel_mode: KernelMode,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            batch_rows: WRITER_BATCH_ROWS,
            max_row_group_rows: WRITER_MAX_ROW_GROUP_ROWS,
            max_row_group_bytes: 0,
            dictionary_policy: DictionaryPolicy::Default,
            kernel_mode: KernelMode::Auto,
        }
    }
}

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
    current_prepared: Option<PreparedBatch>,
    next_row: usize,
    exhausted: bool,
    validation: bool,
    checksum: u64,
    stats: ReaderStats,
}

impl ParquetRowSource {
    pub fn open(path: impl AsRef<Path>, validation: bool) -> Result<Self> {
        Self::open_with_options(path, validation, ReaderOptions::default())
    }

    pub fn open_with_options(
        path: impl AsRef<Path>,
        validation: bool,
        options: ReaderOptions,
    ) -> Result<Self> {
        if options.batch_rows == 0 {
            return Err(CodecError::InvalidState(
                "reader batch rows must be positive".into(),
            ));
        }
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
        let codec = FlinkRowCodec::new_with_kernel_mode(schema, options.kernel_mode)?;
        Ok(Self {
            reader: builder.with_batch_size(options.batch_rows).build()?,
            codec,
            descriptor,
            current_batch: None,
            current_prepared: None,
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
                        self.current_prepared = Some(self.codec.prepare_batch(&batch)?);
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
                let prepared = self.current_prepared.as_ref().expect("batch prepared");
                match builder.append_prepared_batch(batch, self.next_row, prepared) {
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
                self.current_prepared = None;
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
        if self.validation {
            let validated = page::validate_page(
                &page_buffer[..built.used_bytes],
                self.codec.fixed_part_bytes(),
                self.codec.schema_fingerprint(),
            )?;
            for payload in validated.rows {
                self.checksum = page::fnv1a64_update(self.checksum, payload);
            }
        }
        self.stats.rows += built.row_count as u64;
        self.stats.pages += 1;
        self.stats.payload_bytes += built.payload_bytes;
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
    adaptive: Option<Box<AdaptiveWriterState>>,
    codec: FlinkRowCodec,
    validation: bool,
    checksum: u64,
    stats: WriterStats,
    first_failure: Option<String>,
    max_row_group_bytes: usize,
}

struct AdaptiveWriterState {
    output_file: File,
    output_path: PathBuf,
    arrow_schema: Arc<arrow_schema::Schema>,
    writer_options: WriterOptions,
    sampler: AdaptiveDictionarySampler,
    pending_batches: Vec<RecordBatch>,
}

impl ParquetRowSink {
    pub fn create(path: impl AsRef<Path>, schema: &RowSchema, validation: bool) -> Result<Self> {
        Self::create_with_options(path, schema, validation, WriterOptions::default())
    }

    pub fn create_with_options(
        path: impl AsRef<Path>,
        schema: &RowSchema,
        validation: bool,
        options: WriterOptions,
    ) -> Result<Self> {
        if options.batch_rows == 0 || options.max_row_group_rows == 0 {
            return Err(CodecError::InvalidState(
                "writer batch rows and maximum row-group rows must be positive".into(),
            ));
        }
        schema.validate_lineitem()?;
        let output_path = path.as_ref().to_path_buf();
        let file = File::create(&output_path)?;
        let arrow_schema = Arc::new(schema.to_arrow());
        let (writer, adaptive) = match options.dictionary_policy {
            DictionaryPolicy::Default | DictionaryPolicy::Off => (
                Some(Self::open_writer(
                    file,
                    Arc::clone(&arrow_schema),
                    options,
                    None,
                    schema,
                )?),
                None,
            ),
            DictionaryPolicy::Adaptive => {
                let adaptive = AdaptiveWriterState {
                    output_file: file,
                    output_path,
                    arrow_schema,
                    writer_options: options,
                    sampler: AdaptiveDictionarySampler::new(schema),
                    pending_batches: Vec::new(),
                };
                (None, Some(Box::new(adaptive)))
            }
        };
        Ok(Self {
            writer,
            adaptive,
            codec: FlinkRowCodec::new_with_kernel_mode(schema.clone(), options.kernel_mode)?,
            validation,
            checksum: FNV1A64_OFFSET,
            stats: WriterStats::default(),
            first_failure: None,
            max_row_group_bytes: options.max_row_group_bytes,
        })
    }

    fn open_writer(
        file: File,
        arrow_schema: Arc<arrow_schema::Schema>,
        options: WriterOptions,
        dictionary_columns: Option<&[bool]>,
        schema: &RowSchema,
    ) -> Result<ArrowWriter<File>> {
        let mut properties = WriterProperties::builder()
            .set_write_batch_size(options.batch_rows)
            .set_max_row_group_row_count(Some(options.max_row_group_rows));
        properties = match options.dictionary_policy {
            DictionaryPolicy::Default => properties,
            DictionaryPolicy::Off => properties.set_dictionary_enabled(false),
            DictionaryPolicy::Adaptive => {
                let dictionary_columns = dictionary_columns.ok_or_else(|| {
                    CodecError::InvalidState(
                        "adaptive dictionary writer opened before sampling".into(),
                    )
                })?;
                if dictionary_columns.len() != schema.arity() {
                    return Err(CodecError::InvalidState(format!(
                        "adaptive dictionary decision count {} does not match schema arity {}",
                        dictionary_columns.len(),
                        schema.arity()
                    )));
                }
                let mut adaptive = properties.set_dictionary_enabled(false);
                for (field, enabled) in schema.fields.iter().zip(dictionary_columns) {
                    if *enabled {
                        adaptive = adaptive.set_column_dictionary_enabled(
                            ColumnPath::new(vec![field.name.clone()]),
                            true,
                        );
                    }
                }
                adaptive
            }
        };
        Ok(ArrowWriter::try_new(
            file,
            arrow_schema,
            Some(properties.build()),
        )?)
    }

    fn initialize_adaptive_writer(&mut self) -> Result<()> {
        if self.writer.is_some() {
            return Ok(());
        }
        let mut adaptive = self.adaptive.take().ok_or_else(|| {
            CodecError::InvalidState("writer is already closed or not adaptive".into())
        })?;
        let dictionary_columns = adaptive.sampler.dictionary_columns();
        self.writer = Some(
            Self::open_writer(
                adaptive.output_file,
                Arc::clone(&adaptive.arrow_schema),
                adaptive.writer_options,
                Some(&dictionary_columns),
                self.codec.schema(),
            )
            .map_err(|error| {
                CodecError::InvalidState(format!(
                    "failed to initialize adaptive writer {}: {error}",
                    adaptive.output_path.display()
                ))
            })?,
        );
        for batch in mem::take(&mut adaptive.pending_batches) {
            self.write_batch(&batch)?;
        }
        Ok(())
    }

    fn write_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| CodecError::InvalidState("writer is not initialized".into()))?;
        writer.write(batch)?;
        if self.max_row_group_bytes > 0 && writer.in_progress_size() >= self.max_row_group_bytes {
            writer.flush()?;
        }
        Ok(())
    }

    pub fn write_page(&mut self, page_buffer: &[u8]) -> Result<()> {
        if let Some(failure) = &self.first_failure {
            return Err(CodecError::InvalidState(format!(
                "writer is poisoned by an earlier failure: {failure}"
            )));
        }
        let operation = (|| -> Result<(usize, u64, u64)> {
            let validated = page::validate_page(
                page_buffer,
                self.codec.fixed_part_bytes(),
                self.codec.schema_fingerprint(),
            )?;
            if validated.info.row_count == 0 {
                return Err(CodecError::InvalidPage(
                    "empty pages are not writable".into(),
                ));
            }
            let mut checksum = self.checksum;
            if self.validation {
                for payload in &validated.rows {
                    checksum = page::fnv1a64_update(checksum, payload);
                }
            }
            let rows = validated.info.row_count;
            let payload_bytes = validated.payload_bytes;
            let batch = self.codec.decode_validated_page(validated)?;
            if let Some(adaptive) = self.adaptive.as_mut() {
                adaptive.sampler.observe(&batch)?;
                let sample_complete = adaptive.sampler.is_complete();
                adaptive.pending_batches.push(batch);
                if sample_complete {
                    self.initialize_adaptive_writer()?;
                }
            } else {
                self.write_batch(&batch)?;
            }
            Ok((rows, payload_bytes, checksum))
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
        let initialize_result = if self.writer.is_none() {
            self.initialize_adaptive_writer()
        } else {
            Ok(())
        };
        if let Err(error) = initialize_result {
            if let Some(failure) = self.first_failure {
                return Err(CodecError::InvalidState(format!(
                    "writer was poisoned by its first failure: {failure}"
                )));
            }
            return Err(error);
        }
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
