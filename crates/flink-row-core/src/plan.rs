//! Compiled codec: created once per schema (design doc section 7).

use crate::error::{CodecError, Result};
use crate::schema::{FieldType, RowSchema};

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

pub struct FlinkRowCodec {
    pub(crate) schema: RowSchema,
    pub(crate) schema_fingerprint: u64,
    pub(crate) null_bytes: usize,
    pub(crate) fixed_bytes: usize,
    pub(crate) plans: Vec<FieldPlan>,
}

impl FlinkRowCodec {
    pub fn new(schema: RowSchema) -> Result<Self> {
        // Flink's BinaryRowData payload is host-native-endian; the MVP
        // supports little-endian hosts only (design doc 5.3).
        if cfg!(target_endian = "big") {
            return Err(CodecError::UnsupportedSchema(
                "big-endian hosts are not supported by this codec".into(),
            ));
        }

        let null_bytes = schema.null_bitmap_bytes();
        let fixed_bytes = schema.fixed_part_bytes();
        let mut plans = Vec::with_capacity(schema.arity());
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
        }

        Ok(Self {
            schema_fingerprint: schema.fingerprint(),
            schema,
            null_bytes,
            fixed_bytes,
            plans,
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
}
