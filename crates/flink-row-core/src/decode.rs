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

//! BinaryRowData page -> RecordBatch decoder (design doc section 10.1).
//!
//! - validate page envelope and every row record before reading payloads
//! - fixed-width columns: preallocate value + validity buffers
//! - strings: validate inline/external forms, two-pass offset building
//! - never decode bytes from a null slot

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, RecordBatch, RecordBatchOptions, StringArray,
};
use arrow_buffer::{
    BooleanBufferBuilder, Buffer, NullBuffer, NullBufferBuilder, OffsetBuffer, ScalarBuffer,
};

use crate::error::{CodecError, Result};
use crate::page::{self, ValidatedPage};
use crate::plan::{FlinkRowCodec, KernelMode, PlanKind};

/// RowKind::INSERT — the only kind the MVP data path emits and accepts.
const ROW_KIND_INSERT: u8 = 0;
const VARIABLE_TILE_ROWS: usize = 128;

struct PreparedBytes {
    refs: Vec<(usize, usize)>,
    total: usize,
}

impl FlinkRowCodec {
    /// Validate a committed page and decode all its rows into a RecordBatch.
    pub fn decode_page(&self, page: &[u8]) -> Result<RecordBatch> {
        let validated = page::validate_page(page, self.fixed_bytes, self.schema_fingerprint)?;
        self.decode_validated_page(validated)
    }

    /// Decode a page whose common envelope validation has already completed.
    pub(crate) fn decode_validated_page(
        &self,
        validated: ValidatedPage<'_>,
    ) -> Result<RecordBatch> {
        let rows = validated.rows;
        let column_nulls = self.validate_and_transpose_nulls(&rows)?;
        let variable_columns = self.prepare_variable_columns(&rows, &column_nulls)?;

        // Pass 2: transpose columns per the compiled plan.
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.plans.len());
        for (field, (plan, nulls)) in self.plans.iter().zip(column_nulls).enumerate() {
            columns.push(self.decode_column(
                &rows,
                plan,
                nulls,
                variable_columns[field].as_ref(),
            )?);
        }

        if self.plans.is_empty() {
            // Zero-column batches carry their row count via options.
            let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
            Ok(RecordBatch::try_new_with_options(
                self.arrow_schema.clone(),
                columns,
                &options,
            )?)
        } else {
            Ok(RecordBatch::try_new(self.arrow_schema.clone(), columns)?)
        }
    }

    /// Validate all variable-width references in one tiled, row-major pass.
    /// The prepared offsets are then copied column-wise into Arrow buffers.
    fn prepare_variable_columns(
        &self,
        rows: &[&[u8]],
        column_nulls: &[Option<NullBuffer>],
    ) -> Result<Vec<Option<PreparedBytes>>> {
        let mut prepared: Vec<Option<PreparedBytes>> = self
            .plans
            .iter()
            .map(|plan| match plan.kind {
                PlanKind::Str | PlanKind::Bin => Some(PreparedBytes {
                    refs: Vec::with_capacity(rows.len()),
                    total: 0,
                }),
                _ => None,
            })
            .collect();

        for tile_start in (0..rows.len()).step_by(VARIABLE_TILE_ROWS) {
            let tile_end = (tile_start + VARIABLE_TILE_ROWS).min(rows.len());
            for (row, &payload) in rows.iter().enumerate().take(tile_end).skip(tile_start) {
                for (field, column) in prepared.iter_mut().enumerate() {
                    let Some(column) = column else { continue };
                    let valid = column_nulls[field]
                        .as_ref()
                        .is_none_or(|nulls| nulls.is_valid(row));
                    let value_ref = if valid {
                        self.validate_byte_ref(payload, self.plans[field].slot, row)?
                    } else {
                        (0, 0)
                    };
                    column.total = column.total.checked_add(value_ref.1).ok_or_else(|| {
                        CodecError::InvalidRow {
                            row,
                            reason: format!("column {field} value size overflow"),
                        }
                    })?;
                    if column.total > i32::MAX as usize {
                        return Err(CodecError::InvalidPage(format!(
                            "variable column {field} exceeds i32 offset range"
                        )));
                    }
                    column.refs.push(value_ref);
                }
            }
        }
        Ok(prepared)
    }

    fn validate_byte_ref(&self, payload: &[u8], slot: usize, row: usize) -> Result<(usize, usize)> {
        let word = u64::from_le_bytes(payload[slot..slot + 8].try_into().unwrap());
        if word & (1u64 << 63) != 0 {
            let len = ((word >> 56) & 0x7f) as usize;
            if len > 7 {
                return Err(CodecError::InvalidRow {
                    row,
                    reason: format!("inline variable payload length {len} exceeds 7 bytes"),
                });
            }
            return Ok((slot, len));
        }

        let offset = (word >> 32) as usize;
        let len = (word & 0xffff_ffff) as usize;
        if offset < self.fixed_bytes {
            return Err(CodecError::InvalidRow {
                row,
                reason: format!("variable payload offset {offset} points into the fixed part"),
            });
        }
        let end = offset
            .checked_add(len)
            .ok_or_else(|| CodecError::InvalidRow {
                row,
                reason: "variable payload range overflow".into(),
            })?;
        if end > payload.len() {
            return Err(CodecError::InvalidRow {
                row,
                reason: format!(
                    "variable payload [{offset}, {end}) exceeds row of {} bytes",
                    payload.len()
                ),
            });
        }
        Ok((offset, len))
    }

    /// Validate RowKind and the complete required-field null contract once per
    /// row. In the same row-major pass, transpose physical null bits into one
    /// Arrow validity buffer for each nullable field. This works for arbitrary
    /// mixtures of required, nullable, null-heavy, and null-free columns.
    fn validate_and_transpose_nulls(&self, rows: &[&[u8]]) -> Result<Vec<Option<NullBuffer>>> {
        let mut builders: Vec<Option<NullBufferBuilder>> = self
            .plans
            .iter()
            .map(|plan| plan.nullable.then(|| NullBufferBuilder::new(rows.len())))
            .collect();
        for (row, payload) in rows.iter().enumerate() {
            if payload[0] != ROW_KIND_INSERT {
                return Err(CodecError::InvalidRow {
                    row,
                    reason: format!("unsupported RowKind {:#x}", payload[0]),
                });
            }
            for (byte, mask) in self.required_null_masks.iter().enumerate() {
                if payload[byte] & mask != 0 {
                    return Err(CodecError::InvalidRow {
                        row,
                        reason: "a required field's physical null bit is set".into(),
                    });
                }
            }
            for (field, builder) in builders.iter_mut().enumerate() {
                if let Some(builder) = builder {
                    let bit = field + 8;
                    builder.append(payload[bit / 8] & (1 << (bit % 8)) == 0);
                }
            }
        }
        Ok(builders
            .into_iter()
            .map(|builder| builder.and_then(|mut builder| builder.finish()))
            .collect())
    }

    fn decode_column(
        &self,
        rows: &[&[u8]],
        plan: &crate::plan::FieldPlan,
        nulls: Option<NullBuffer>,
        prepared_bytes: Option<&PreparedBytes>,
    ) -> Result<ArrayRef> {
        // Validity was transposed during the one row-major safety pass above;
        // never decode bytes from a null slot.
        let is_valid = |r: usize| match &nulls {
            Some(nb) => nb.is_valid(r),
            None => true,
        };

        let slot = plan.slot;
        let n = rows.len();
        match &plan.kind {
            PlanKind::Boolean => {
                let mut values = BooleanBufferBuilder::new(n);
                for (r, p) in rows.iter().enumerate() {
                    values.append(is_valid(r) && p[slot] != 0);
                }
                Ok(std::sync::Arc::new(BooleanArray::new(
                    values.finish(),
                    nulls,
                )))
            }
            PlanKind::I8 => {
                let mut values = Vec::with_capacity(n);
                for (r, p) in rows.iter().enumerate() {
                    values.push(if is_valid(r) { p[slot] as i8 } else { 0 });
                }
                Ok(std::sync::Arc::new(Int8Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::I16 => {
                let mut values = Vec::with_capacity(n);
                for (r, p) in rows.iter().enumerate() {
                    values.push(if is_valid(r) {
                        i16::from_le_bytes([p[slot], p[slot + 1]])
                    } else {
                        0
                    });
                }
                Ok(std::sync::Arc::new(Int16Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::I32 => {
                let values = self.gather_i32(rows, slot, &nulls, |bits| bits as i32);
                Ok(std::sync::Arc::new(Int32Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::I64 => {
                let values = self.gather_i64(rows, slot, &nulls, |bits| bits as i64);
                Ok(std::sync::Arc::new(Int64Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::F32 => {
                let values = self.gather_i32(rows, slot, &nulls, f32::from_bits);
                Ok(std::sync::Arc::new(Float32Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::F64 => {
                let values = self.gather_i64(rows, slot, &nulls, f64::from_bits);
                Ok(std::sync::Arc::new(Float64Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::Date => {
                let values = self.gather_i32(rows, slot, &nulls, |bits| bits as i32);
                Ok(std::sync::Arc::new(Date32Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::Decimal { precision, scale } => {
                let values = self.gather_i64(rows, slot, &nulls, |bits| bits as i64 as i128);
                let array = Decimal128Array::new(ScalarBuffer::from(values), nulls)
                    .with_precision_and_scale(*precision, *scale)?;
                Ok(std::sync::Arc::new(array))
            }
            PlanKind::Str => {
                let (offsets, values) = self
                    .copy_prepared_bytes(rows, prepared_bytes.expect("string references prepared"));
                let array = StringArray::new(
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    Buffer::from_vec(values),
                    nulls,
                );
                Ok(std::sync::Arc::new(array))
            }
            PlanKind::Bin => {
                let (offsets, values) = self
                    .copy_prepared_bytes(rows, prepared_bytes.expect("binary references prepared"));
                let array = BinaryArray::new(
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    Buffer::from_vec(values),
                    nulls,
                );
                Ok(std::sync::Arc::new(array))
            }
        }
    }

    fn copy_prepared_bytes(&self, rows: &[&[u8]], prepared: &PreparedBytes) -> (Vec<i32>, Vec<u8>) {
        let mut offsets: Vec<i32> = Vec::with_capacity(rows.len() + 1);
        let mut values: Vec<u8> = Vec::with_capacity(prepared.total);
        offsets.push(0);
        for (p, &(start, len)) in rows.iter().zip(&prepared.refs) {
            values.extend_from_slice(&p[start..start + len]);
            offsets.push(values.len() as i32);
        }
        (offsets, values)
    }

    fn gather_i32<T, F>(
        &self,
        rows: &[&[u8]],
        slot: usize,
        nulls: &Option<NullBuffer>,
        convert: F,
    ) -> Vec<T>
    where
        F: Fn(u32) -> T,
    {
        #[cfg(target_arch = "x86_64")]
        if self.kernel_mode == KernelMode::Avx2 && gather_offsets_fit(rows, slot) {
            // SAFETY: codec construction verified AVX2 at runtime; page
            // validation guarantees every fixed slot is in bounds.
            return unsafe { gather_i32_avx2(rows, slot, nulls, convert) };
        }
        rows.iter()
            .enumerate()
            .map(|(row, payload)| {
                if nulls.as_ref().is_none_or(|nulls| nulls.is_valid(row)) {
                    convert(u32::from_le_bytes(
                        payload[slot..slot + 4].try_into().unwrap(),
                    ))
                } else {
                    convert(0)
                }
            })
            .collect()
    }

    fn gather_i64<T, F>(
        &self,
        rows: &[&[u8]],
        slot: usize,
        nulls: &Option<NullBuffer>,
        convert: F,
    ) -> Vec<T>
    where
        F: Fn(u64) -> T,
    {
        #[cfg(target_arch = "x86_64")]
        if self.kernel_mode == KernelMode::Avx2 && gather_offsets_fit(rows, slot) {
            // SAFETY: codec construction verified AVX2 at runtime; page
            // validation guarantees every fixed slot is in bounds.
            return unsafe { gather_i64_avx2(rows, slot, nulls, convert) };
        }
        rows.iter()
            .enumerate()
            .map(|(row, payload)| {
                if nulls.as_ref().is_none_or(|nulls| nulls.is_valid(row)) {
                    convert(u64::from_le_bytes(
                        payload[slot..slot + 8].try_into().unwrap(),
                    ))
                } else {
                    convert(0)
                }
            })
            .collect()
    }
}

#[cfg(target_arch = "x86_64")]
fn gather_offsets_fit(rows: &[&[u8]], slot: usize) -> bool {
    let Some(first) = rows.first() else {
        return true;
    };
    let base = first.as_ptr() as usize;
    rows.last().is_none_or(|last| {
        (last.as_ptr() as usize)
            .checked_sub(base)
            .and_then(|offset| offset.checked_add(slot))
            .is_some_and(|offset| offset <= i32::MAX as usize)
    })
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn gather_i32_avx2<T, F>(
    rows: &[&[u8]],
    slot: usize,
    nulls: &Option<NullBuffer>,
    convert: F,
) -> Vec<T>
where
    F: Fn(u32) -> T,
{
    use std::arch::x86_64::{
        __m256i, _mm256_i32gather_epi32, _mm256_loadu_si256, _mm256_storeu_si256,
    };

    let mut values = Vec::with_capacity(rows.len());
    let Some(first) = rows.first() else {
        return values;
    };
    let base = first.as_ptr();
    let mut row = 0;
    while row + 8 <= rows.len() {
        let mut indices = [0i32; 8];
        for (lane, payload) in rows[row..row + 8].iter().enumerate() {
            indices[lane] = (payload.as_ptr() as usize - base as usize + slot) as i32;
        }
        // SAFETY: arrays have the exact vector width and unaligned loads/stores
        // are used; gathered addresses were page-validated above.
        let index_vector = unsafe { _mm256_loadu_si256(indices.as_ptr().cast::<__m256i>()) };
        let gathered = unsafe { _mm256_i32gather_epi32(base.cast::<i32>(), index_vector, 1) };
        let mut bits = [0u32; 8];
        unsafe { _mm256_storeu_si256(bits.as_mut_ptr().cast::<__m256i>(), gathered) };
        for (lane, &lane_bits) in bits.iter().enumerate() {
            let valid = nulls
                .as_ref()
                .is_none_or(|nulls| nulls.is_valid(row + lane));
            values.push(convert(if valid { lane_bits } else { 0 }));
        }
        row += 8;
    }
    for (tail, payload) in rows[row..].iter().enumerate() {
        let valid = nulls
            .as_ref()
            .is_none_or(|nulls| nulls.is_valid(row + tail));
        let bits = if valid {
            u32::from_le_bytes(payload[slot..slot + 4].try_into().unwrap())
        } else {
            0
        };
        values.push(convert(bits));
    }
    values
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn gather_i64_avx2<T, F>(
    rows: &[&[u8]],
    slot: usize,
    nulls: &Option<NullBuffer>,
    convert: F,
) -> Vec<T>
where
    F: Fn(u64) -> T,
{
    use std::arch::x86_64::{
        __m128i, __m256i, _mm256_i32gather_epi64, _mm256_storeu_si256, _mm_loadu_si128,
    };

    let mut values = Vec::with_capacity(rows.len());
    let Some(first) = rows.first() else {
        return values;
    };
    let base = first.as_ptr();
    let mut row = 0;
    while row + 4 <= rows.len() {
        let mut indices = [0i32; 4];
        for (lane, payload) in rows[row..row + 4].iter().enumerate() {
            indices[lane] = (payload.as_ptr() as usize - base as usize + slot) as i32;
        }
        let index_vector = unsafe { _mm_loadu_si128(indices.as_ptr().cast::<__m128i>()) };
        let gathered = unsafe { _mm256_i32gather_epi64(base.cast::<i64>(), index_vector, 1) };
        let mut bits = [0u64; 4];
        unsafe { _mm256_storeu_si256(bits.as_mut_ptr().cast::<__m256i>(), gathered) };
        for (lane, &lane_bits) in bits.iter().enumerate() {
            let valid = nulls
                .as_ref()
                .is_none_or(|nulls| nulls.is_valid(row + lane));
            values.push(convert(if valid { lane_bits } else { 0 }));
        }
        row += 4;
    }
    for (tail, payload) in rows[row..].iter().enumerate() {
        let valid = nulls
            .as_ref()
            .is_none_or(|nulls| nulls.is_valid(row + tail));
        let bits = if valid {
            u64::from_le_bytes(payload[slot..slot + 8].try_into().unwrap())
        } else {
            0
        };
        values.push(convert(bits));
    }
    values
}
