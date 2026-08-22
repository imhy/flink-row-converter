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

//! Compiled codec: created once per schema (design doc section 7).

use crate::error::{CodecError, Result};
use crate::schema::{FieldType, RowSchema};
use std::sync::Arc;

/// Per-field compiled plan. `slot` is the byte offset of the field's 8-byte
/// fixed slot relative to the row base (`nullBytes + 8 * pos`).
#[derive(Debug, Clone)]
pub(crate) struct FieldPlan {
    pub slot: usize,
    pub nullable: bool,
    pub kind: PlanKind,
}

#[derive(Debug, Clone)]
pub(crate) enum PlanKind {
    Boolean,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
    Date,
    Str,
    Bin,
    Decimal { precision: u8, scale: i8 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KernelMode {
    Scalar,
    Auto,
    Avx2,
}

impl KernelMode {
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "scalar" => Ok(Self::Scalar),
            "auto" => Ok(Self::Auto),
            "avx2" => Ok(Self::Avx2),
            _ => Err(CodecError::InvalidState(format!(
                "invalid kernel mode {value:?}; expected scalar, auto, or avx2"
            ))),
        }
    }

    pub fn resolved(self) -> Result<Self> {
        match self {
            // The current AVX2 gather kernel remains opt-in: Criterion shows
            // it loses on lineitem and variable-width shapes on the reference
            // host. `auto` therefore selects the proven scalar kernel.
            Self::Auto => Ok(Self::Scalar),
            Self::Avx2 => {
                #[cfg(target_arch = "x86_64")]
                if std::arch::is_x86_feature_detected!("avx2") {
                    return Ok(Self::Avx2);
                }
                Err(CodecError::InvalidState(
                    "AVX2 was forced but is unavailable on this CPU".into(),
                ))
            }
            Self::Scalar => Ok(Self::Scalar),
        }
    }
}

pub struct FlinkRowCodec {
    pub(crate) schema: RowSchema,
    pub(crate) schema_fingerprint: u64,
    pub(crate) null_bytes: usize,
    pub(crate) fixed_bytes: usize,
    pub(crate) plans: Vec<FieldPlan>,
    pub(crate) required_null_masks: Vec<u8>,
    pub(crate) arrow_schema: Arc<arrow_schema::Schema>,
    pub(crate) kernel_mode: KernelMode,
}

impl FlinkRowCodec {
    pub fn new(schema: RowSchema) -> Result<Self> {
        Self::new_with_kernel_mode(schema, KernelMode::Auto)
    }

    pub fn new_with_kernel_mode(schema: RowSchema, kernel_mode: KernelMode) -> Result<Self> {
        // Flink's BinaryRowData payload is host-native-endian; the MVP
        // supports little-endian hosts only (design doc 5.3).
        if cfg!(target_endian = "big") {
            return Err(CodecError::UnsupportedSchema(
                "big-endian hosts are not supported by this codec".into(),
            ));
        }

        let null_bytes = schema.null_bitmap_bytes();
        let fixed_bytes = schema.fixed_part_bytes();
        let arrow_schema = Arc::new(schema.to_arrow());
        let mut plans = Vec::with_capacity(schema.arity());
        let mut required_null_masks = vec![0u8; null_bytes];
        for (i, field) in schema.fields.iter().enumerate() {
            let slot = null_bytes + i * 8;
            let kind = match &field.ty {
                FieldType::Boolean => PlanKind::Boolean,
                FieldType::TinyInt => PlanKind::I8,
                FieldType::SmallInt => PlanKind::I16,
                FieldType::Int => PlanKind::I32,
                FieldType::BigInt => PlanKind::I64,
                FieldType::Float => PlanKind::F32,
                FieldType::Double => PlanKind::F64,
                FieldType::Date => PlanKind::Date,
                FieldType::String => PlanKind::Str,
                FieldType::Binary => PlanKind::Bin,
                FieldType::Decimal { precision, scale } => {
                    if *precision == 0 || *precision > 18 {
                        return Err(CodecError::UnsupportedSchema(format!(
                            "field '{}': decimal precision {} is not compact (must be 1..=18)",
                            field.name, precision
                        )));
                    }
                    PlanKind::Decimal {
                        precision: *precision,
                        scale: *scale,
                    }
                }
            };
            plans.push(FieldPlan {
                slot,
                nullable: field.nullable,
                kind,
            });
            if !field.nullable {
                let bit = i + 8;
                required_null_masks[bit / 8] |= 1 << (bit % 8);
            }
        }

        Ok(Self {
            schema_fingerprint: schema.fingerprint(),
            schema,
            null_bytes,
            fixed_bytes,
            plans,
            required_null_masks,
            arrow_schema,
            kernel_mode: kernel_mode.resolved()?,
        })
    }

    pub fn schema(&self) -> &RowSchema {
        &self.schema
    }

    pub fn schema_fingerprint(&self) -> u64 {
        self.schema_fingerprint
    }

    /// Null-bitmap region size in bytes (includes the RowKind byte).
    pub fn null_bitmap_bytes(&self) -> usize {
        self.null_bytes
    }

    /// Fixed-part size in bytes: null bitmap plus one 8-byte slot per field.
    pub fn fixed_part_bytes(&self) -> usize {
        self.fixed_bytes
    }

    pub fn kernel_mode(&self) -> KernelMode {
        self.kernel_mode
    }
}
