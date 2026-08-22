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

//! Native row-page ABI (design doc section 5).
//!
//! All page/row envelope metadata is little-endian; the row payload itself is
//! host-native-endian Flink `BinaryRowData` bytes (LE-only hosts supported).

use crate::error::{CodecError, Result};

pub const PAGE_MAGIC: u32 = 0x3150_5246; // "FRP1"
pub const ABI_MAJOR_VERSION: u16 = 1;
pub const PAGE_HEADER_BYTES: usize = 40;
pub const ROW_HEADER_BYTES: usize = 8; // u32 payload size + u32 flags

/// Flink binary-layout profile this codec implements (Flink 1.20 / 2.x).
pub const FLINK_LAYOUT_VERSION: u32 = 1;

pub const HEADER_OFF_MAGIC: usize = 0;
pub const HEADER_OFF_ABI_MAJOR: usize = 4;
pub const HEADER_OFF_HEADER_SIZE: usize = 6;
pub const HEADER_OFF_FLAGS: usize = 8;
pub const HEADER_OFF_ROW_COUNT: usize = 12;
pub const HEADER_OFF_USED_BYTES: usize = 16;
pub const HEADER_OFF_CAPACITY: usize = 20;
pub const HEADER_OFF_SCHEMA_FINGERPRINT: usize = 24;
pub const HEADER_OFF_FLINK_LAYOUT_VERSION: usize = 32;
pub const HEADER_OFF_RESERVED: usize = 36;

#[inline]
pub const fn align8(n: usize) -> usize {
    (n + 7) & !7
}

fn get_u16(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

fn get_u32(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

fn get_u64(buf: &[u8], off: usize) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&buf[off..off + 8]);
    u64::from_le_bytes(b)
}

/// Parsed and envelope-validated page header (fingerprint check excluded;
/// that is the codec's job).
pub(crate) struct PageHeader {
    pub row_count: usize,
    pub used_bytes: usize,
    pub schema_fingerprint: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageInfo {
    pub row_count: usize,
    pub used_bytes: usize,
    pub capacity: usize,
    pub schema_fingerprint: u64,
}

/// A page whose header, fingerprint, row envelopes, and padding have been
/// validated. Internal consumers pass this value onward instead of scanning
/// the same page again.
pub(crate) struct ValidatedPage<'a> {
    pub info: PageInfo,
    pub rows: Vec<&'a [u8]>,
    #[cfg_attr(not(feature = "parquet"), allow(dead_code))]
    pub payload_bytes: u64,
}

pub const FNV1A64_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A64_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Write the 40-byte page header. Callers must commit this only after all
/// rows have been written successfully (design doc 8.3).
pub(crate) fn write_header(
    page: &mut [u8],
    row_count: u32,
    used_bytes: u32,
    capacity: u32,
    schema_fingerprint: u64,
) {
    page[HEADER_OFF_MAGIC..HEADER_OFF_MAGIC + 4].copy_from_slice(&PAGE_MAGIC.to_le_bytes());
    page[HEADER_OFF_ABI_MAJOR..HEADER_OFF_ABI_MAJOR + 2]
        .copy_from_slice(&ABI_MAJOR_VERSION.to_le_bytes());
    page[HEADER_OFF_HEADER_SIZE..HEADER_OFF_HEADER_SIZE + 2]
        .copy_from_slice(&(PAGE_HEADER_BYTES as u16).to_le_bytes());
    page[HEADER_OFF_FLAGS..HEADER_OFF_FLAGS + 4].copy_from_slice(&0u32.to_le_bytes());
    page[HEADER_OFF_ROW_COUNT..HEADER_OFF_ROW_COUNT + 4].copy_from_slice(&row_count.to_le_bytes());
    page[HEADER_OFF_USED_BYTES..HEADER_OFF_USED_BYTES + 4]
        .copy_from_slice(&used_bytes.to_le_bytes());
    page[HEADER_OFF_CAPACITY..HEADER_OFF_CAPACITY + 4].copy_from_slice(&capacity.to_le_bytes());
    page[HEADER_OFF_SCHEMA_FINGERPRINT..HEADER_OFF_SCHEMA_FINGERPRINT + 8]
        .copy_from_slice(&schema_fingerprint.to_le_bytes());
    page[HEADER_OFF_FLINK_LAYOUT_VERSION..HEADER_OFF_FLINK_LAYOUT_VERSION + 4]
        .copy_from_slice(&FLINK_LAYOUT_VERSION.to_le_bytes());
    page[HEADER_OFF_RESERVED..HEADER_OFF_RESERVED + 4].copy_from_slice(&0u32.to_le_bytes());
}

/// Validate the page envelope (design doc 5.2): magic, ABI version, header
/// size, flags, reserved, layout version, and `usedBytes <= capacity`.
pub(crate) fn parse_header(page: &[u8]) -> Result<PageHeader> {
    if page.len() < PAGE_HEADER_BYTES {
        return Err(CodecError::InvalidPage(format!(
            "page of {} bytes is smaller than the {}-byte header",
            page.len(),
            PAGE_HEADER_BYTES
        )));
    }
    if get_u32(page, HEADER_OFF_MAGIC) != PAGE_MAGIC {
        return Err(CodecError::InvalidPage(format!(
            "bad magic {:#010x}",
            get_u32(page, HEADER_OFF_MAGIC)
        )));
    }
    if get_u16(page, HEADER_OFF_ABI_MAJOR) != ABI_MAJOR_VERSION {
        return Err(CodecError::InvalidPage(format!(
            "unsupported ABI major version {}",
            get_u16(page, HEADER_OFF_ABI_MAJOR)
        )));
    }
    if get_u16(page, HEADER_OFF_HEADER_SIZE) as usize != PAGE_HEADER_BYTES {
        return Err(CodecError::InvalidPage(format!(
            "unsupported header size {}",
            get_u16(page, HEADER_OFF_HEADER_SIZE)
        )));
    }
    if get_u32(page, HEADER_OFF_FLAGS) != 0 {
        return Err(CodecError::InvalidPage(format!(
            "unknown mandatory page flags {:#x}",
            get_u32(page, HEADER_OFF_FLAGS)
        )));
    }
    if get_u32(page, HEADER_OFF_RESERVED) != 0 {
        return Err(CodecError::InvalidPage(
            "reserved header field is not zero".into(),
        ));
    }
    if get_u32(page, HEADER_OFF_FLINK_LAYOUT_VERSION) != FLINK_LAYOUT_VERSION {
        return Err(CodecError::InvalidPage(format!(
            "unsupported Flink layout version {}",
            get_u32(page, HEADER_OFF_FLINK_LAYOUT_VERSION)
        )));
    }
    let used_bytes = get_u32(page, HEADER_OFF_USED_BYTES) as usize;
    let capacity = get_u32(page, HEADER_OFF_CAPACITY) as usize;
    if used_bytes < PAGE_HEADER_BYTES {
        return Err(CodecError::InvalidPage(format!(
            "used bytes {used_bytes} smaller than header size {PAGE_HEADER_BYTES}"
        )));
    }
    if used_bytes > capacity {
        return Err(CodecError::InvalidPage(format!(
            "used bytes {used_bytes} exceed capacity {capacity}"
        )));
    }
    if used_bytes > page.len() {
        return Err(CodecError::InvalidPage(format!(
            "page truncated: used bytes {used_bytes} exceed buffer of {} bytes",
            page.len()
        )));
    }
    Ok(PageHeader {
        row_count: get_u32(page, HEADER_OFF_ROW_COUNT) as usize,
        used_bytes,
        schema_fingerprint: get_u64(page, HEADER_OFF_SCHEMA_FINGERPRINT),
    })
}

pub fn inspect_page(page: &[u8]) -> Result<PageInfo> {
    let header = parse_header(page)?;
    Ok(PageInfo {
        row_count: header.row_count,
        used_bytes: header.used_bytes,
        capacity: get_u32(page, HEADER_OFF_CAPACITY) as usize,
        schema_fingerprint: header.schema_fingerprint,
    })
}

/// Validate all row envelopes and return their unpadded BinaryRow payloads.
pub fn row_payloads(
    page: &[u8],
    fixed_bytes: usize,
    expected_fingerprint: u64,
) -> Result<(PageInfo, Vec<&[u8]>)> {
    let validated = validate_page(page, fixed_bytes, expected_fingerprint)?;
    Ok((validated.info, validated.rows))
}

/// Validate a page once and retain the parsed row payload slices for the
/// decoder, checksum, and accounting paths.
pub(crate) fn validate_page(
    page: &[u8],
    fixed_bytes: usize,
    expected_fingerprint: u64,
) -> Result<ValidatedPage<'_>> {
    let info = inspect_page(page)?;
    if info.schema_fingerprint != expected_fingerprint {
        return Err(CodecError::FingerprintMismatch {
            page: info.schema_fingerprint,
            codec: expected_fingerprint,
        });
    }
    let min_record = ROW_HEADER_BYTES + align8(fixed_bytes);
    if info.row_count > (info.used_bytes - PAGE_HEADER_BYTES) / min_record.max(1) {
        return Err(CodecError::InvalidPage(format!(
            "row count {} cannot fit in {} used bytes",
            info.row_count, info.used_bytes
        )));
    }
    let mut payloads = Vec::with_capacity(info.row_count);
    let mut payload_bytes = 0u64;
    let mut cursor = PAGE_HEADER_BYTES;
    for row in 0..info.row_count {
        let length = get_u32(page, cursor) as usize;
        let flags = get_u32(page, cursor + 4);
        if flags != 0 {
            return Err(CodecError::InvalidPage(format!(
                "row {row}: unknown mandatory row flags {flags:#x}"
            )));
        }
        if length < fixed_bytes {
            return Err(CodecError::InvalidPage(format!(
                "row {row}: length {length} smaller than fixed part {fixed_bytes}"
            )));
        }
        let payload_start = cursor + ROW_HEADER_BYTES;
        let record_end = payload_start
            .checked_add(align8(length))
            .ok_or_else(|| CodecError::InvalidPage(format!("row {row}: offset overflow")))?;
        if record_end > info.used_bytes {
            return Err(CodecError::InvalidPage(format!(
                "row {row}: record extends past used bytes {}",
                info.used_bytes
            )));
        }
        if page[payload_start + length..record_end]
            .iter()
            .any(|byte| *byte != 0)
        {
            return Err(CodecError::InvalidPage(format!(
                "row {row}: record padding is not zero"
            )));
        }
        payloads.push(&page[payload_start..payload_start + length]);
        payload_bytes = payload_bytes
            .checked_add(length as u64)
            .ok_or_else(|| CodecError::InvalidPage("page payload byte count overflow".into()))?;
        cursor = record_end;
    }
    if cursor != info.used_bytes {
        return Err(CodecError::InvalidPage(format!(
            "row count mismatch: records end at {cursor}, used bytes {}",
            info.used_bytes
        )));
    }
    Ok(ValidatedPage {
        info,
        rows: payloads,
        payload_bytes,
    })
}

pub fn fnv1a64_update(mut checksum: u64, bytes: &[u8]) -> u64 {
    for byte in bytes {
        checksum ^= *byte as u64;
        checksum = checksum.wrapping_mul(FNV1A64_PRIME);
    }
    checksum
}
