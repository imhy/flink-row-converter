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

//! RecordBatch -> BinaryRowData page encoder (design doc section 8).
//!
//! - exact row size computation with checked arithmetic
//! - zero row region, write null bits + fixed slots
//! - inline strings (0..=7 bytes, marker 0x80|len) and external
//!   offset/length strings appended in schema field order
//! - commit page header only after all rows succeed

use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, RecordBatch, StringArray,
};

use crate::error::{CodecError, Result};
use crate::page::{self, align8, PAGE_HEADER_BYTES, ROW_HEADER_BYTES};
use crate::plan::{FlinkRowCodec, PlanKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageBuildResult {
    pub row_count: usize,
    pub used_bytes: usize,
    pub payload_bytes: u64,
}

/// Batch-level validation and exact row/record sizing, computed once and
/// reused when one Arrow batch spans multiple row pages.
pub(crate) struct PreparedBatch {
    row_sizes: Vec<usize>,
    record_prefix: Vec<usize>,
}

/// Append complete records from one or more Arrow batches, then atomically
/// commit a single page header with [`PageBuilder::finish`].
pub struct PageBuilder<'codec, 'page> {
    codec: &'codec FlinkRowCodec,
    page: &'page mut [u8],
    cursor: usize,
    row_count: usize,
    payload_bytes: u64,
}

impl<'codec, 'page> PageBuilder<'codec, 'page> {
    pub fn new(codec: &'codec FlinkRowCodec, page: &'page mut [u8]) -> Result<Self> {
        let capacity = page.len();
        if capacity < PAGE_HEADER_BYTES {
            return Err(CodecError::InvalidPage(format!(
                "page of {capacity} bytes is smaller than the {PAGE_HEADER_BYTES}-byte header"
            )));
        }
        if capacity > u32::MAX as usize {
            return Err(CodecError::InvalidPage(
                "page capacity exceeds u32::MAX".into(),
            ));
        }
        page[..PAGE_HEADER_BYTES].fill(0);
        Ok(Self {
            codec,
            page,
            cursor: PAGE_HEADER_BYTES,
            row_count: 0,
            payload_bytes: 0,
        })
    }

    pub fn row_count(&self) -> usize {
        self.row_count
    }

    pub fn used_bytes(&self) -> usize {
        self.cursor
    }

    /// Append rows beginning at `start`. A return of zero means this page is
    /// full; `RowTooLarge` is returned only when the empty page cannot hold
    /// the first candidate row.
    pub fn append_batch(&mut self, batch: &RecordBatch, start: usize) -> Result<usize> {
        let prepared = self.codec.prepare_batch(batch)?;
        self.append_prepared_batch(batch, start, &prepared)
    }

    pub(crate) fn append_prepared_batch(
        &mut self,
        batch: &RecordBatch,
        start: usize,
        prepared: &PreparedBatch,
    ) -> Result<usize> {
        if start > batch.num_rows() {
            return Err(CodecError::InvalidRow {
                row: start,
                reason: format!("start exceeds batch row count {}", batch.num_rows()),
            });
        }
        if batch.num_columns() != self.codec.schema.arity() {
            return Err(CodecError::UnsupportedSchema(format!(
                "batch has {} columns, codec arity is {}",
                batch.num_columns(),
                self.codec.schema.arity()
            )));
        }
        if prepared.row_sizes.len() != batch.num_rows()
            || prepared.record_prefix.len() != batch.num_rows() + 1
        {
            return Err(CodecError::InvalidState(
                "prepared row sizes do not match the Arrow batch".into(),
            ));
        }
        let cols: Vec<Col> = self
            .codec
            .plans
            .iter()
            .enumerate()
            .map(|(i, plan)| Col::resolve(batch, i, plan, false))
            .collect::<Result<_>>()?;

        let initial_count = self.row_count;
        let available = self.page.len() - self.cursor;
        let prefix_base = prepared.record_prefix[start];
        let appended = prepared.record_prefix[start + 1..]
            .partition_point(|end| end - prefix_base <= available);
        if appended == 0 && start < batch.num_rows() && self.row_count == 0 {
            return Err(CodecError::RowTooLarge {
                size: PAGE_HEADER_BYTES
                    + (prepared.record_prefix[start + 1] - prepared.record_prefix[start]),
                capacity: self.page.len(),
            });
        }
        for row in start..start + appended {
            let row_size = prepared.row_sizes[row];
            let record_size = prepared.record_prefix[row + 1] - prepared.record_prefix[row];
            let end = self.cursor + record_size;
            self.codec
                .encode_row(&cols, row, row_size, &mut self.page[self.cursor..end])?;
            self.cursor = end;
            self.row_count += 1;
            self.payload_bytes =
                self.payload_bytes
                    .checked_add(row_size as u64)
                    .ok_or_else(|| {
                        CodecError::InvalidPage("page payload byte count overflow".into())
                    })?;
        }
        Ok(self.row_count - initial_count)
    }

    pub fn finish(self) -> Result<PageBuildResult> {
        if self.row_count > u32::MAX as usize {
            return Err(CodecError::InvalidPage(
                "page row count exceeds u32::MAX".into(),
            ));
        }
        page::write_header(
            self.page,
            self.row_count as u32,
            self.cursor as u32,
            self.page.len() as u32,
            self.codec.schema_fingerprint,
        );
        Ok(PageBuildResult {
            row_count: self.row_count,
            used_bytes: self.cursor,
            payload_bytes: self.payload_bytes,
        })
    }
}

/// Typed views over the batch columns, resolved once per `encode_batch` call.
enum Col<'a> {
    Bool(&'a BooleanArray),
    I8(&'a Int8Array),
    I16(&'a Int16Array),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    F32(&'a Float32Array),
    F64(&'a Float64Array),
    Date(&'a Date32Array),
    Str(&'a StringArray),
    Bin(&'a BinaryArray),
    Dec(&'a Decimal128Array),
}

impl<'a> Col<'a> {
    fn null_count(&self) -> usize {
        match self {
            Col::Bool(a) => a.null_count(),
            Col::I8(a) => a.null_count(),
            Col::I16(a) => a.null_count(),
            Col::I32(a) => a.null_count(),
            Col::I64(a) => a.null_count(),
            Col::F32(a) => a.null_count(),
            Col::F64(a) => a.null_count(),
            Col::Date(a) => a.null_count(),
            Col::Str(a) => a.null_count(),
            Col::Bin(a) => a.null_count(),
            Col::Dec(a) => a.null_count(),
        }
    }

    fn resolve(
        batch: &'a RecordBatch,
        idx: usize,
        plan: &crate::plan::FieldPlan,
        validate_values: bool,
    ) -> Result<Col<'a>> {
        let array = batch.column(idx);
        let mismatch = || {
            CodecError::UnsupportedSchema(format!(
                "column {} ({}) does not match the codec schema",
                idx,
                array.data_type()
            ))
        };
        let col = match &plan.kind {
            PlanKind::Boolean => Col::Bool(array.as_any().downcast_ref().ok_or_else(mismatch)?),
            PlanKind::I8 => Col::I8(array.as_any().downcast_ref().ok_or_else(mismatch)?),
            PlanKind::I16 => Col::I16(array.as_any().downcast_ref().ok_or_else(mismatch)?),
            PlanKind::I32 => Col::I32(array.as_any().downcast_ref().ok_or_else(mismatch)?),
            PlanKind::I64 => Col::I64(array.as_any().downcast_ref().ok_or_else(mismatch)?),
            PlanKind::F32 => Col::F32(array.as_any().downcast_ref().ok_or_else(mismatch)?),
            PlanKind::F64 => Col::F64(array.as_any().downcast_ref().ok_or_else(mismatch)?),
            PlanKind::Date => Col::Date(array.as_any().downcast_ref().ok_or_else(mismatch)?),
            PlanKind::Str => Col::Str(array.as_any().downcast_ref().ok_or_else(mismatch)?),
            PlanKind::Bin => Col::Bin(array.as_any().downcast_ref().ok_or_else(mismatch)?),
            PlanKind::Decimal { .. } => {
                Col::Dec(array.as_any().downcast_ref().ok_or_else(mismatch)?)
            }
        };
        if validate_values && !plan.nullable && col.null_count() != 0 {
            return Err(CodecError::InvalidRow {
                row: 0,
                reason: format!("required column {idx} contains null values"),
            });
        }
        if validate_values {
            if let Col::Dec(array) = &col {
                for (row, value) in array.iter().enumerate() {
                    if let Some(value) = value {
                        i64::try_from(value).map_err(|_| CodecError::InvalidRow {
                            row,
                            reason: "decimal unscaled value does not fit i64 (compact)".into(),
                        })?;
                    }
                }
            }
        }
        Ok(col)
    }
}

impl FlinkRowCodec {
    pub(crate) fn prepare_batch(&self, batch: &RecordBatch) -> Result<PreparedBatch> {
        if batch.num_columns() != self.schema.arity() {
            return Err(CodecError::UnsupportedSchema(format!(
                "batch has {} columns, codec arity is {}",
                batch.num_columns(),
                self.schema.arity()
            )));
        }
        let cols: Vec<Col> = self
            .plans
            .iter()
            .enumerate()
            .map(|(i, plan)| Col::resolve(batch, i, plan, true))
            .collect::<Result<_>>()?;
        let mut row_sizes = Vec::with_capacity(batch.num_rows());
        let mut record_prefix = Vec::with_capacity(batch.num_rows() + 1);
        record_prefix.push(0usize);
        for row in 0..batch.num_rows() {
            let row_size = self.row_size(&cols, row)?;
            let record_size = ROW_HEADER_BYTES
                .checked_add(align8(row_size))
                .ok_or_else(|| CodecError::InvalidRow {
                    row,
                    reason: "row size overflow".into(),
                })?;
            let prefix = record_prefix[row].checked_add(record_size).ok_or_else(|| {
                CodecError::InvalidRow {
                    row,
                    reason: "batch record size overflow".into(),
                }
            })?;
            row_sizes.push(row_size);
            record_prefix.push(prefix);
        }
        Ok(PreparedBatch {
            row_sizes,
            record_prefix,
        })
    }

    /// Encode rows of `batch` (starting at row 0) into `page` until the page
    /// is full; returns the number of rows written. The page capacity is the
    /// slice length. Returns `RowTooLarge` when not even the first row fits.
    ///
    /// Callers resume with `batch.slice(n, batch.num_rows() - n)`.
    pub fn encode_batch(&self, batch: &RecordBatch, page: &mut [u8]) -> Result<usize> {
        let mut builder = PageBuilder::new(self, page)?;
        builder.append_batch(batch, 0)?;
        let result = builder.finish()?;
        Ok(result.row_count)
    }

    /// Exact encoded row size: fixed part plus 8-aligned variable payloads
    /// for external (>= 8 byte) strings/binaries. Decimal range and required
    /// nullability are validated once when the batch is prepared.
    fn row_size(&self, cols: &[Col], row: usize) -> Result<usize> {
        let mut size = self.fixed_bytes;
        for (plan, col) in self.plans.iter().zip(cols) {
            match col {
                Col::Str(a) if !plan.nullable || !a.is_null(row) => {
                    let len = a.value(row).len();
                    if len >= 8 {
                        size = checked_grow(size, len, row)?;
                    }
                }
                Col::Bin(a) if !plan.nullable || !a.is_null(row) => {
                    let len = a.value(row).len();
                    if len >= 8 {
                        size = checked_grow(size, len, row)?;
                    }
                }
                _ => {}
            }
        }
        Ok(size)
    }

    /// Write one complete row record (header + payload + padding) into `dst`.
    /// Only bytes not overwritten by values are zeroed: metadata, null/fixed
    /// regions, variable padding, and record padding.
    fn encode_row(&self, cols: &[Col], row: usize, row_size: usize, dst: &mut [u8]) -> Result<()> {
        dst[..ROW_HEADER_BYTES].fill(0);
        dst[0..4].copy_from_slice(&(row_size as u32).to_le_bytes());

        let payload = &mut dst[ROW_HEADER_BYTES..ROW_HEADER_BYTES + row_size];
        payload[..self.fixed_bytes].fill(0);
        let mut var_cursor = self.fixed_bytes;

        for (i, (plan, col)) in self.plans.iter().zip(cols).enumerate() {
            let slot = plan.slot;
            macro_rules! nullable {
                ($array:expr) => {
                    if plan.nullable && $array.is_null(row) {
                        let bit = i + 8;
                        payload[bit / 8] |= 1 << (bit % 8);
                        true
                    } else {
                        false
                    }
                };
            }
            match col {
                Col::Bool(a) => {
                    if !nullable!(a) {
                        payload[slot] = a.value(row) as u8;
                    }
                }
                Col::I8(a) => {
                    if !nullable!(a) {
                        payload[slot] = a.value(row) as u8;
                    }
                }
                Col::I16(a) => {
                    if !nullable!(a) {
                        payload[slot..slot + 2].copy_from_slice(&a.value(row).to_le_bytes());
                    }
                }
                Col::I32(a) => {
                    if !nullable!(a) {
                        payload[slot..slot + 4].copy_from_slice(&a.value(row).to_le_bytes());
                    }
                }
                Col::I64(a) => {
                    if !nullable!(a) {
                        payload[slot..slot + 8].copy_from_slice(&a.value(row).to_le_bytes());
                    }
                }
                Col::F32(a) => {
                    if !nullable!(a) {
                        payload[slot..slot + 4]
                            .copy_from_slice(&a.value(row).to_bits().to_le_bytes());
                    }
                }
                Col::F64(a) => {
                    if !nullable!(a) {
                        payload[slot..slot + 8]
                            .copy_from_slice(&a.value(row).to_bits().to_le_bytes());
                    }
                }
                Col::Date(a) => {
                    if !nullable!(a) {
                        payload[slot..slot + 4].copy_from_slice(&a.value(row).to_le_bytes());
                    }
                }
                Col::Dec(a) => {
                    if !nullable!(a) {
                        let unscaled = a.value(row) as i64;
                        payload[slot..slot + 8].copy_from_slice(&unscaled.to_le_bytes());
                    }
                }
                Col::Str(a) => {
                    if !nullable!(a) {
                        self.encode_bytes(payload, slot, &mut var_cursor, a.value(row).as_bytes())
                    }
                }
                Col::Bin(a) => {
                    if !nullable!(a) {
                        self.encode_bytes(payload, slot, &mut var_cursor, a.value(row))
                    }
                }
            }
        }
        dst[ROW_HEADER_BYTES + row_size..].fill(0);
        Ok(())
    }

    /// Write a string/binary value: inline for 0..=7 bytes (payload in the
    /// low slot bytes, marker `0x80 | len` in the most significant slot
    /// byte), external for >= 8 bytes (`(offset << 32) | len`, payload
    /// appended at `var_cursor` with zero padding to 8 bytes). Matches
    /// `AbstractBinaryWriter.writeBytesToFixLenPart` / `writeBytesToVarLenPart`
    /// on little-endian hosts.
    fn encode_bytes(&self, payload: &mut [u8], slot: usize, var_cursor: &mut usize, bytes: &[u8]) {
        let len = bytes.len();
        if len <= 7 {
            payload[slot..slot + len].copy_from_slice(bytes);
            payload[slot + 7] = 0x80 | len as u8;
        } else {
            let offset_and_len = ((*var_cursor as u64) << 32) | (len as u64);
            payload[slot..slot + 8].copy_from_slice(&offset_and_len.to_le_bytes());
            payload[*var_cursor..*var_cursor + len].copy_from_slice(bytes);
            payload[*var_cursor + len..*var_cursor + align8(len)].fill(0);
            *var_cursor += align8(len);
        }
    }
}

fn checked_grow(size: usize, len: usize, row: usize) -> Result<usize> {
    size.checked_add(align8(len))
        .ok_or_else(|| CodecError::InvalidRow {
            row,
            reason: "row size overflow".into(),
        })
}
