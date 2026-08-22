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
use arrow_buffer::{BooleanBufferBuilder, Buffer, NullBufferBuilder, OffsetBuffer, ScalarBuffer};

use crate::error::{CodecError, Result};
use crate::page::{self, align8, PAGE_HEADER_BYTES, ROW_HEADER_BYTES};
use crate::plan::{FlinkRowCodec, PlanKind};

/// RowKind::INSERT — the only kind the MVP data path emits and accepts.
const ROW_KIND_INSERT: u8 = 0;

impl FlinkRowCodec {
    /// Validate a committed page and decode all its rows into a RecordBatch.
    pub fn decode_page(&self, page: &[u8]) -> Result<RecordBatch> {
        let header = page::parse_header(page)?;
        if header.schema_fingerprint != self.schema_fingerprint {
            return Err(CodecError::FingerprintMismatch {
                page: header.schema_fingerprint,
                codec: self.schema_fingerprint,
            });
        }

        // Cheap feasibility bound before trusting rowCount for allocation.
        let min_record = ROW_HEADER_BYTES + align8(self.fixed_bytes);
        if header.row_count > (header.used_bytes - PAGE_HEADER_BYTES) / min_record.max(1) {
            return Err(CodecError::InvalidPage(format!(
                "row count {} cannot fit in {} used bytes",
                header.row_count, header.used_bytes
            )));
        }

        // Pass 1: validate every row record envelope before reading payloads.
        let mut rows: Vec<&[u8]> = Vec::with_capacity(header.row_count);
        let mut cursor = PAGE_HEADER_BYTES;
        for row in 0..header.row_count {
            let len = u32::from_le_bytes([
                page[cursor],
                page[cursor + 1],
                page[cursor + 2],
                page[cursor + 3],
            ]) as usize;
            let flags = u32::from_le_bytes([
                page[cursor + 4],
                page[cursor + 5],
                page[cursor + 6],
                page[cursor + 7],
            ]);
            if flags != 0 {
                return Err(CodecError::InvalidPage(format!(
                    "row {row}: unknown mandatory row flags {flags:#x}"
                )));
            }
            if len < self.fixed_bytes {
                return Err(CodecError::InvalidPage(format!(
                    "row {row}: length {len} smaller than fixed part {}",
                    self.fixed_bytes
                )));
            }
            let payload_start = cursor + ROW_HEADER_BYTES;
            let record_end = payload_start
                .checked_add(align8(len))
                .ok_or_else(|| CodecError::InvalidPage(format!("row {row}: offset overflow")))?;
            if record_end > header.used_bytes {
                return Err(CodecError::InvalidPage(format!(
                    "row {row}: record extends past used bytes {}",
                    header.used_bytes
                )));
            }
            if page[payload_start + len..record_end]
                .iter()
                .any(|&b| b != 0)
            {
                return Err(CodecError::InvalidPage(format!(
                    "row {row}: record padding is not zero"
                )));
            }
            rows.push(&page[payload_start..payload_start + len]);
            cursor = record_end;
        }
        if cursor != header.used_bytes {
            return Err(CodecError::InvalidPage(format!(
                "row count mismatch: records end at {cursor}, used bytes {}",
                header.used_bytes
            )));
        }

        // Pass 2: transpose columns per the compiled plan.
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.plans.len());
        for (i, plan) in self.plans.iter().enumerate() {
            columns.push(self.decode_column(&rows, i, plan)?);
        }

        let schema = self.schema.to_arrow();
        if self.plans.is_empty() {
            // Zero-column batches carry their row count via options.
            let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
            Ok(RecordBatch::try_new_with_options(
                std::sync::Arc::new(schema),
                columns,
                &options,
            )?)
        } else {
            Ok(RecordBatch::try_new(std::sync::Arc::new(schema), columns)?)
        }
    }

    fn decode_column(
        &self,
        rows: &[&[u8]],
        field: usize,
        plan: &crate::plan::FieldPlan,
    ) -> Result<ArrayRef> {
        // Resolve validity first: never decode bytes from a null slot, and
        // fail closed on a physical null for a required field (design doc 12).
        let mut nulls = NullBufferBuilder::new(rows.len());
        for (r, payload) in rows.iter().enumerate() {
            if payload[0] != ROW_KIND_INSERT {
                return Err(CodecError::InvalidRow {
                    row: r,
                    reason: format!("unsupported RowKind {:#x}", payload[0]),
                });
            }
            let bit = field + 8;
            let is_null = payload[bit / 8] & (1 << (bit % 8)) != 0;
            if is_null && !plan.nullable {
                return Err(CodecError::InvalidRow {
                    row: r,
                    reason: format!("field {field} is required but the physical null bit is set"),
                });
            }
            nulls.append(!is_null);
        }
        let nulls = nulls.finish();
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
                let mut values = Vec::with_capacity(n);
                for (r, p) in rows.iter().enumerate() {
                    values.push(if is_valid(r) {
                        i32::from_le_bytes([p[slot], p[slot + 1], p[slot + 2], p[slot + 3]])
                    } else {
                        0
                    });
                }
                Ok(std::sync::Arc::new(Int32Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::I64 => {
                let mut values = Vec::with_capacity(n);
                for (r, p) in rows.iter().enumerate() {
                    values.push(if is_valid(r) {
                        i64::from_le_bytes(p[slot..slot + 8].try_into().unwrap())
                    } else {
                        0
                    });
                }
                Ok(std::sync::Arc::new(Int64Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::F32 => {
                let mut values = Vec::with_capacity(n);
                for (r, p) in rows.iter().enumerate() {
                    values.push(if is_valid(r) {
                        f32::from_bits(u32::from_le_bytes([
                            p[slot],
                            p[slot + 1],
                            p[slot + 2],
                            p[slot + 3],
                        ]))
                    } else {
                        0.0
                    });
                }
                Ok(std::sync::Arc::new(Float32Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::F64 => {
                let mut values = Vec::with_capacity(n);
                for (r, p) in rows.iter().enumerate() {
                    values.push(if is_valid(r) {
                        f64::from_bits(u64::from_le_bytes(p[slot..slot + 8].try_into().unwrap()))
                    } else {
                        0.0
                    });
                }
                Ok(std::sync::Arc::new(Float64Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::Date => {
                let mut values = Vec::with_capacity(n);
                for (r, p) in rows.iter().enumerate() {
                    values.push(if is_valid(r) {
                        i32::from_le_bytes([p[slot], p[slot + 1], p[slot + 2], p[slot + 3]])
                    } else {
                        0
                    });
                }
                Ok(std::sync::Arc::new(Date32Array::new(
                    ScalarBuffer::from(values),
                    nulls,
                )))
            }
            PlanKind::Decimal { precision, scale } => {
                let mut values: Vec<i128> = Vec::with_capacity(n);
                for (r, p) in rows.iter().enumerate() {
                    values.push(if is_valid(r) {
                        i64::from_le_bytes(p[slot..slot + 8].try_into().unwrap()) as i128
                    } else {
                        0
                    });
                }
                let array = Decimal128Array::new(ScalarBuffer::from(values), nulls)
                    .with_precision_and_scale(*precision, *scale)?;
                Ok(std::sync::Arc::new(array))
            }
            PlanKind::Str => {
                let (offsets, values) = self.decode_bytes(rows, slot, n, &is_valid)?;
                let array = StringArray::new(
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    Buffer::from_vec(values),
                    nulls,
                );
                Ok(std::sync::Arc::new(array))
            }
            PlanKind::Bin => {
                let (offsets, values) = self.decode_bytes(rows, slot, n, &is_valid)?;
                let array = BinaryArray::new(
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    Buffer::from_vec(values),
                    nulls,
                );
                Ok(std::sync::Arc::new(array))
            }
        }
    }

    /// Two-pass variable-width decode: validate every inline/external
    /// reference and collect lengths, then allocate exactly once and copy
    /// (design doc 10.1).
    fn decode_bytes(
        &self,
        rows: &[&[u8]],
        slot: usize,
        n: usize,
        is_valid: &dyn Fn(usize) -> bool,
    ) -> Result<(Vec<i32>, Vec<u8>)> {
        // Pass 1: validate references, collect (payload offset, len).
        let mut refs: Vec<(usize, usize)> = Vec::with_capacity(n);
        let mut total: usize = 0;
        for (r, p) in rows.iter().enumerate() {
            if !is_valid(r) {
                refs.push((0, 0));
                continue;
            }
            let word = u64::from_le_bytes(p[slot..slot + 8].try_into().unwrap());
            if word & (1u64 << 63) != 0 {
                // Inline: marker byte 0x80 | len in the most significant byte,
                // payload in the low bytes (little-endian host).
                let len = ((word >> 56) & 0x7f) as usize;
                refs.push((slot, len));
            } else {
                // External: high 32 bits offset from row base, low 32 length.
                let offset = (word >> 32) as usize;
                let len = (word & 0xffff_ffff) as usize;
                if offset < self.fixed_bytes {
                    return Err(CodecError::InvalidRow {
                        row: r,
                        reason: format!(
                            "variable payload offset {offset} points into the fixed part"
                        ),
                    });
                }
                let end = offset
                    .checked_add(len)
                    .ok_or_else(|| CodecError::InvalidRow {
                        row: r,
                        reason: "variable payload range overflow".into(),
                    })?;
                if end > p.len() {
                    return Err(CodecError::InvalidRow {
                        row: r,
                        reason: format!(
                            "variable payload [{offset}, {end}) exceeds row of {} bytes",
                            p.len()
                        ),
                    });
                }
                refs.push((offset, len));
            }
            total = total
                .checked_add(refs[r].1)
                .ok_or_else(|| CodecError::InvalidRow {
                    row: r,
                    reason: "column value size overflow".into(),
                })?;
        }
        if total > i32::MAX as usize {
            return Err(CodecError::InvalidPage(format!(
                "variable column of {total} bytes exceeds i32 offset range"
            )));
        }

        // Pass 2: copy payloads into exactly-sized buffers.
        let mut offsets: Vec<i32> = Vec::with_capacity(n + 1);
        let mut values: Vec<u8> = Vec::with_capacity(total);
        offsets.push(0);
        for (r, p) in rows.iter().enumerate() {
            let (start, len) = refs[r];
            values.extend_from_slice(&p[start..start + len]);
            offsets.push(values.len() as i32);
        }
        Ok((offsets, values))
    }
}
