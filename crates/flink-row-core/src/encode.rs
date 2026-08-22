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
}

/// Append complete records from one or more Arrow batches, then atomically
/// commit a single page header with [`PageBuilder::finish`].
pub struct PageBuilder<'codec, 'page> {
    codec: &'codec FlinkRowCodec,
    page: &'page mut [u8],
    cursor: usize,
    row_count: usize,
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
        let cols: Vec<Col> = self
            .codec
            .plans
            .iter()
            .enumerate()
            .map(|(i, plan)| Col::resolve(batch, i, &plan.kind))
            .collect::<Result<_>>()?;

        let initial_count = self.row_count;
        for row in start..batch.num_rows() {
            let row_size = self.codec.row_size(&cols, row)?;
            let record_size = ROW_HEADER_BYTES
                .checked_add(align8(row_size))
                .ok_or_else(|| CodecError::InvalidRow {
                    row,
                    reason: "row size overflow".into(),
                })?;
            let end =
                self.cursor
                    .checked_add(record_size)
                    .ok_or_else(|| CodecError::InvalidRow {
                        row,
                        reason: "page offset overflow".into(),
                    })?;
            if end > self.page.len() {
                if self.row_count == 0 {
                    return Err(CodecError::RowTooLarge {
                        size: PAGE_HEADER_BYTES + record_size,
                        capacity: self.page.len(),
                    });
                }
                break;
            }
            self.codec
                .encode_row(&cols, row, row_size, &mut self.page[self.cursor..end])?;
            self.cursor = end;
            self.row_count += 1;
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
    fn is_null(&self, row: usize) -> bool {
        match self {
            Col::Bool(a) => a.is_null(row),
            Col::I8(a) => a.is_null(row),
            Col::I16(a) => a.is_null(row),
            Col::I32(a) => a.is_null(row),
            Col::I64(a) => a.is_null(row),
            Col::F32(a) => a.is_null(row),
            Col::F64(a) => a.is_null(row),
            Col::Date(a) => a.is_null(row),
            Col::Str(a) => a.is_null(row),
            Col::Bin(a) => a.is_null(row),
            Col::Dec(a) => a.is_null(row),
        }
    }

    fn resolve(batch: &'a RecordBatch, idx: usize, kind: &PlanKind) -> Result<Col<'a>> {
        let array = batch.column(idx);
        let mismatch = || {
            CodecError::UnsupportedSchema(format!(
                "column {} ({}) does not match the codec schema",
                idx,
                array.data_type()
            ))
        };
        Ok(match kind {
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
        })
    }
}

impl FlinkRowCodec {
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
    /// for external (>= 8 byte) strings/binaries. Validates decimal range.
    fn row_size(&self, cols: &[Col], row: usize) -> Result<usize> {
        let mut size = self.fixed_bytes;
        for col in cols {
            match col {
                Col::Str(a) if !a.is_null(row) => {
                    let len = a.value(row).len();
                    if len >= 8 {
                        size = checked_grow(size, len, row)?;
                    }
                }
                Col::Bin(a) if !a.is_null(row) => {
                    let len = a.value(row).len();
                    if len >= 8 {
                        size = checked_grow(size, len, row)?;
                    }
                }
                Col::Dec(a) if !a.is_null(row) => {
                    // Compact decimal: unscaled value must fit an i64.
                    i64::try_from(a.value(row)).map_err(|_| CodecError::InvalidRow {
                        row,
                        reason: "decimal unscaled value does not fit i64 (compact)".into(),
                    })?;
                }
                _ => {}
            }
        }
        Ok(size)
    }

    /// Write one complete row record (header + payload + padding) into `dst`.
    /// The whole record region is zeroed first, matching a fresh Java
    /// `BinaryRowWriter`; RowKind INSERT is 0, so byte 0 is left zero.
    fn encode_row(&self, cols: &[Col], row: usize, row_size: usize, dst: &mut [u8]) -> Result<()> {
        dst.fill(0);
        dst[0..4].copy_from_slice(&(row_size as u32).to_le_bytes());
        // dst[4..8]: row flags = 0 (already zeroed).

        let payload = &mut dst[ROW_HEADER_BYTES..ROW_HEADER_BYTES + row_size];
        let mut var_cursor = self.fixed_bytes;

        for (i, (plan, col)) in self.plans.iter().zip(cols).enumerate() {
            if col.is_null(row) {
                // Null bit for field i is bit (i + 8); the slot stays zero.
                let bit = i + 8;
                payload[bit / 8] |= 1 << (bit % 8);
                continue;
            }
            let slot = plan.slot;
            match col {
                Col::Bool(a) => payload[slot] = a.value(row) as u8,
                Col::I8(a) => payload[slot] = a.value(row) as u8,
                Col::I16(a) => payload[slot..slot + 2].copy_from_slice(&a.value(row).to_le_bytes()),
                Col::I32(a) => payload[slot..slot + 4].copy_from_slice(&a.value(row).to_le_bytes()),
                Col::I64(a) => payload[slot..slot + 8].copy_from_slice(&a.value(row).to_le_bytes()),
                Col::F32(a) => {
                    payload[slot..slot + 4].copy_from_slice(&a.value(row).to_bits().to_le_bytes())
                }
                Col::F64(a) => {
                    payload[slot..slot + 8].copy_from_slice(&a.value(row).to_bits().to_le_bytes())
                }
                Col::Date(a) => {
                    payload[slot..slot + 4].copy_from_slice(&a.value(row).to_le_bytes())
                }
                Col::Dec(a) => {
                    let unscaled =
                        i64::try_from(a.value(row)).map_err(|_| CodecError::InvalidRow {
                            row,
                            reason: "decimal unscaled value does not fit i64 (compact)".into(),
                        })?;
                    payload[slot..slot + 8].copy_from_slice(&unscaled.to_le_bytes());
                }
                Col::Str(a) => {
                    self.encode_bytes(payload, slot, &mut var_cursor, a.value(row).as_bytes())
                }
                Col::Bin(a) => self.encode_bytes(payload, slot, &mut var_cursor, a.value(row)),
            }
        }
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
