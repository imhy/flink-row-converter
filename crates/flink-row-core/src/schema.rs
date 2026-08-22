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

//! MVP schema model: a flat row of primitive fields.
//!
//! The schema descriptor is the Rust-side source of truth for the MVP; the
//! Java fixture generator mirrors it from a Flink `RowType`.

use arrow_schema::{DataType, Field as ArrowField, Schema};

use crate::error::{CodecError, Result};

/// MVP logical field types (flat primitives + string/binary + compact decimal).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldType {
    Boolean,
    TinyInt,
    SmallInt,
    Int,
    BigInt,
    /// IEEE-754 single precision, bit-exact (NaN payloads, -0.0 preserved).
    Float,
    /// IEEE-754 double precision, bit-exact (NaN payloads, -0.0 preserved).
    Double,
    /// Days since the Unix epoch (Arrow `Date32`, Flink `DATE`).
    Date,
    /// Flink VARCHAR/CHAR normalized to StringData.
    String,
    /// Flink BINARY/VARBINARY.
    Binary,
    /// Compact decimal only: precision 1..=18, unscaled i64 in the fixed slot.
    Decimal {
        precision: u8,
        scale: i8,
    },
    // Post-MVP candidates:
    // Time, Decimal non-compact, Timestamp { precision },
    // Array(..), Map(..), Row(..), ...
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub ty: FieldType,
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowSchema {
    pub fields: Vec<Field>,
}

impl RowSchema {
    pub const LINEITEM_ARITY: usize = 16;

    pub fn arity(&self) -> usize {
        self.fields.len()
    }

    /// Flink BinaryRowData: null bitmap rounded up to whole 8-byte words,
    /// including the leading RowKind byte (design doc 6.1,
    /// `BinaryRowData.calculateBitSetWidthInBytes`).
    pub fn null_bitmap_bytes(&self) -> usize {
        let n = self.arity();
        (n + 63 + 8) / 64 * 8
    }

    pub fn fixed_part_bytes(&self) -> usize {
        self.null_bitmap_bytes() + self.arity() * 8
    }

    /// Stable fingerprint for the page-header schema check (design doc 5.2).
    ///
    /// FNV-1a over a canonical serialization: a version tag, then per field
    /// (in order) a type tag, the decimal precision/scale when present, and
    /// the nullability flag. Field names are intentionally excluded; the page
    /// ABI pins layout, not naming.
    pub fn fingerprint(&self) -> u64 {
        const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
        const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

        let mut hash = FNV_OFFSET;
        let mut feed = |bytes: &[u8]| {
            for &b in bytes {
                hash ^= b as u64;
                hash = hash.wrapping_mul(FNV_PRIME);
            }
        };

        feed(b"FRC1");
        for field in &self.fields {
            match &field.ty {
                FieldType::Boolean => feed(&[1]),
                FieldType::TinyInt => feed(&[2]),
                FieldType::SmallInt => feed(&[3]),
                FieldType::Int => feed(&[4]),
                FieldType::BigInt => feed(&[5]),
                FieldType::Float => feed(&[6]),
                FieldType::Double => feed(&[7]),
                FieldType::Date => feed(&[8]),
                FieldType::String => feed(&[9]),
                FieldType::Binary => feed(&[10]),
                FieldType::Decimal { precision, scale } => {
                    feed(&[11, *precision, *scale as u8]);
                }
            }
            feed(&[field.nullable as u8]);
        }
        hash
    }

    /// Map an Arrow schema onto the MVP type set (design doc 7.1). Anything
    /// outside the canonical MVP set is rejected with `UnsupportedSchema`.
    pub fn from_arrow(schema: &Schema) -> Result<Self> {
        let mut fields = Vec::with_capacity(schema.fields().len());
        for f in schema.fields() {
            let ty = match f.data_type() {
                DataType::Boolean => FieldType::Boolean,
                DataType::Int8 => FieldType::TinyInt,
                DataType::Int16 => FieldType::SmallInt,
                DataType::Int32 => FieldType::Int,
                DataType::Int64 => FieldType::BigInt,
                DataType::Float32 => FieldType::Float,
                DataType::Float64 => FieldType::Double,
                DataType::Date32 => FieldType::Date,
                DataType::Utf8 => FieldType::String,
                DataType::Binary => FieldType::Binary,
                DataType::Decimal128(precision, scale) => {
                    if *precision == 0 || *precision > 18 {
                        return Err(CodecError::UnsupportedSchema(format!(
                            "field '{}': Decimal128(p={}) is not compact (precision must be 1..=18)",
                            f.name(),
                            precision
                        )));
                    }
                    FieldType::Decimal {
                        precision: *precision,
                        scale: *scale,
                    }
                }
                other => {
                    return Err(CodecError::UnsupportedSchema(format!(
                        "field '{}': unsupported Arrow type {}",
                        f.name(),
                        other
                    )));
                }
            };
            fields.push(Field {
                name: f.name().clone(),
                ty,
                nullable: f.is_nullable(),
            });
        }
        Ok(Self { fields })
    }

    /// Reconstruct the canonical Arrow schema for this row schema.
    ///
    /// Names and nullability round-trip; field metadata is not part of the
    /// MVP schema model and is not preserved.
    pub fn to_arrow(&self) -> Schema {
        let fields: Vec<ArrowField> = self
            .fields
            .iter()
            .map(|f| {
                let dt = match &f.ty {
                    FieldType::Boolean => DataType::Boolean,
                    FieldType::TinyInt => DataType::Int8,
                    FieldType::SmallInt => DataType::Int16,
                    FieldType::Int => DataType::Int32,
                    FieldType::BigInt => DataType::Int64,
                    FieldType::Float => DataType::Float32,
                    FieldType::Double => DataType::Float64,
                    FieldType::Date => DataType::Date32,
                    FieldType::String => DataType::Utf8,
                    FieldType::Binary => DataType::Binary,
                    FieldType::Decimal { precision, scale } => {
                        DataType::Decimal128(*precision, *scale)
                    }
                };
                ArrowField::new(&f.name, dt, f.nullable)
            })
            .collect();
        Schema::new(fields)
    }

    /// Parse the strict, line-oriented schema descriptor shared with Java.
    pub fn parse_descriptor(text: &str) -> Result<Self> {
        if text.contains('\r') {
            return Err(CodecError::UnsupportedSchema(
                "carriage returns are not allowed in schema descriptors".into(),
            ));
        }
        let mut lines = text.lines();
        let header = lines
            .next()
            .ok_or_else(|| CodecError::UnsupportedSchema("schema descriptor is empty".into()))?;
        let arity = header
            .strip_prefix("arity=")
            .and_then(|value| value.parse::<usize>().ok())
            .ok_or_else(|| {
                CodecError::UnsupportedSchema(format!("invalid arity header {header:?}"))
            })?;

        let mut fields = Vec::with_capacity(arity);
        for (line_number, line) in lines.enumerate() {
            if line.is_empty() {
                return Err(CodecError::UnsupportedSchema(format!(
                    "empty field line {}",
                    line_number + 2
                )));
            }
            let (name, rest) = line.split_once(',').ok_or_else(|| {
                CodecError::UnsupportedSchema(format!("invalid field line {line:?}"))
            })?;
            let (type_name, nullable_name) = rest.rsplit_once(',').ok_or_else(|| {
                CodecError::UnsupportedSchema(format!("invalid field line {line:?}"))
            })?;
            if name.is_empty() || name.contains('\n') || name.contains('\r') {
                return Err(CodecError::UnsupportedSchema(format!(
                    "invalid field name {name:?}"
                )));
            }
            if fields.iter().any(|field: &Field| field.name == name) {
                return Err(CodecError::UnsupportedSchema(format!(
                    "duplicate field name {name:?}"
                )));
            }
            let nullable = match nullable_name {
                "true" => true,
                "false" => false,
                _ => {
                    return Err(CodecError::UnsupportedSchema(format!(
                        "invalid nullability {nullable_name:?}"
                    )))
                }
            };
            let ty = parse_field_type(type_name)?;
            fields.push(Field {
                name: name.to_owned(),
                ty,
                nullable,
            });
        }
        if fields.len() != arity {
            return Err(CodecError::UnsupportedSchema(format!(
                "descriptor arity {arity} does not match {} field lines",
                fields.len()
            )));
        }
        Ok(Self { fields })
    }

    pub fn descriptor(&self) -> String {
        let mut descriptor = format!("arity={}\n", self.arity());
        for field in &self.fields {
            descriptor.push_str(&field.name);
            descriptor.push(',');
            descriptor.push_str(field_type_name(&field.ty).as_str());
            descriptor.push(',');
            descriptor.push_str(if field.nullable { "true" } else { "false" });
            descriptor.push('\n');
        }
        descriptor
    }

    /// Enforce the one schema accepted by the MVP data path.
    pub fn validate_lineitem(&self) -> Result<()> {
        let expected = Self::lineitem();
        if self == &expected {
            Ok(())
        } else {
            Err(CodecError::UnsupportedSchema(format!(
                "schema is not the required TPC-H lineitem schema; expected:\n{}actual:\n{}",
                expected.descriptor(),
                self.descriptor()
            )))
        }
    }

    pub fn lineitem() -> Self {
        use FieldType::{BigInt, Date, Int, String as StringType};
        let fields = vec![
            ("l_orderkey", BigInt),
            ("l_partkey", BigInt),
            ("l_suppkey", BigInt),
            ("l_linenumber", Int),
            (
                "l_quantity",
                FieldType::Decimal {
                    precision: 15,
                    scale: 2,
                },
            ),
            (
                "l_extendedprice",
                FieldType::Decimal {
                    precision: 15,
                    scale: 2,
                },
            ),
            (
                "l_discount",
                FieldType::Decimal {
                    precision: 15,
                    scale: 2,
                },
            ),
            (
                "l_tax",
                FieldType::Decimal {
                    precision: 15,
                    scale: 2,
                },
            ),
            ("l_returnflag", StringType),
            ("l_linestatus", StringType),
            ("l_shipdate", Date),
            ("l_commitdate", Date),
            ("l_receiptdate", Date),
            ("l_shipinstruct", StringType),
            ("l_shipmode", StringType),
            ("l_comment", StringType),
        ]
        .into_iter()
        .map(|(name, ty)| Field {
            name: name.into(),
            ty,
            nullable: false,
        })
        .collect();
        Self { fields }
    }
}

fn parse_field_type(name: &str) -> Result<FieldType> {
    Ok(match name {
        "boolean" => FieldType::Boolean,
        "tinyint" => FieldType::TinyInt,
        "smallint" => FieldType::SmallInt,
        "int" => FieldType::Int,
        "bigint" => FieldType::BigInt,
        "float" => FieldType::Float,
        "double" => FieldType::Double,
        "date" => FieldType::Date,
        "string" => FieldType::String,
        "binary" => FieldType::Binary,
        decimal if decimal.starts_with("decimal(") && decimal.ends_with(')') => {
            let values: Vec<_> = decimal[8..decimal.len() - 1].split(',').collect();
            if values.len() != 2 {
                return Err(CodecError::UnsupportedSchema(format!(
                    "invalid decimal type {decimal:?}"
                )));
            }
            let precision = values[0].parse::<u8>().map_err(|_| {
                CodecError::UnsupportedSchema(format!("invalid decimal precision in {decimal:?}"))
            })?;
            let scale = values[1].parse::<i8>().map_err(|_| {
                CodecError::UnsupportedSchema(format!("invalid decimal scale in {decimal:?}"))
            })?;
            if precision == 0 || precision > 18 || scale < 0 || scale as u8 > precision {
                return Err(CodecError::UnsupportedSchema(format!(
                    "unsupported compact decimal {decimal:?}"
                )));
            }
            FieldType::Decimal { precision, scale }
        }
        _ => {
            return Err(CodecError::UnsupportedSchema(format!(
                "unsupported field type {name:?}"
            )))
        }
    })
}

fn field_type_name(ty: &FieldType) -> String {
    match ty {
        FieldType::Boolean => "boolean".into(),
        FieldType::TinyInt => "tinyint".into(),
        FieldType::SmallInt => "smallint".into(),
        FieldType::Int => "int".into(),
        FieldType::BigInt => "bigint".into(),
        FieldType::Float => "float".into(),
        FieldType::Double => "double".into(),
        FieldType::Date => "date".into(),
        FieldType::String => "string".into(),
        FieldType::Binary => "binary".into(),
        FieldType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
    }
}
