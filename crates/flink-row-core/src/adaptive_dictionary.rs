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

//! Bounded, schema-generic sampling for Parquet dictionary selection.

use std::collections::HashSet;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, RecordBatch, StringArray,
};

use crate::error::{CodecError, Result};
use crate::{FieldType, RowSchema};

pub(crate) const SAMPLE_ROWS: usize = 65_536;
const MIN_SAVINGS_PERCENT: u64 = 20;
const MAX_DISTINCT_VALUE_BYTES_PER_COLUMN: u64 = 8 * 1024 * 1024;

fn decimal_length_from_precision(precision: u8) -> usize {
    (((10.0_f64.powi(precision as i32) + 1.0).log2() + 1.0) / 8.0).ceil() as usize
}

#[derive(Debug, Hash, PartialEq, Eq)]
enum SampleValue {
    Boolean(bool),
    TinyInt(i8),
    SmallInt(i16),
    Int(i32),
    BigInt(i64),
    Float(u32),
    Double(u64),
    Date(i32),
    String(Vec<u8>),
    Binary(Vec<u8>),
    Decimal(i128),
}

#[derive(Debug)]
struct ColumnSample {
    ty: FieldType,
    non_null_count: u64,
    plain_value_bytes: u64,
    distinct_value_bytes: u64,
    distinct_values: HashSet<SampleValue>,
    distinct_tracking_complete: bool,
}

impl ColumnSample {
    fn new(ty: FieldType) -> Self {
        Self {
            ty,
            non_null_count: 0,
            plain_value_bytes: 0,
            distinct_value_bytes: 0,
            distinct_values: HashSet::new(),
            distinct_tracking_complete: true,
        }
    }

    fn observe(&mut self, batch: &RecordBatch, column_index: usize, rows: usize) -> Result<()> {
        let array = batch.column(column_index);
        for row in 0..rows {
            if array.is_null(row) {
                continue;
            }
            let (value, encoded_bytes) = sample_value(&self.ty, array.as_ref(), row)?;
            self.non_null_count += 1;
            self.plain_value_bytes = self.plain_value_bytes.saturating_add(encoded_bytes);
            if !self.distinct_tracking_complete || self.distinct_values.contains(&value) {
                continue;
            }
            let next_distinct_bytes = self.distinct_value_bytes.saturating_add(encoded_bytes);
            if next_distinct_bytes > MAX_DISTINCT_VALUE_BYTES_PER_COLUMN {
                self.distinct_tracking_complete = false;
                self.distinct_values.clear();
                continue;
            }
            self.distinct_value_bytes = next_distinct_bytes;
            self.distinct_values.insert(value);
        }
        Ok(())
    }

    fn dictionary_is_beneficial(&self) -> bool {
        if matches!(self.ty, FieldType::Boolean)
            || self.non_null_count == 0
            || !self.distinct_tracking_complete
        {
            return false;
        }

        let distinct_count = self.distinct_values.len() as u64;
        let index_bits = if distinct_count <= 1 {
            0
        } else {
            u64::BITS as u64 - (distinct_count - 1).leading_zeros() as u64
        };
        // One byte stores the bit width. The rest is a conservative bit-packed
        // estimate; RLE runs can only improve on this for repeated values.
        let index_bytes = 1_u64.saturating_add(
            self.non_null_count
                .saturating_mul(index_bits)
                .saturating_add(7)
                / 8,
        );
        let dictionary_bytes = self.distinct_value_bytes.saturating_add(index_bytes);
        dictionary_bytes.saturating_mul(100)
            <= self
                .plain_value_bytes
                .saturating_mul(100 - MIN_SAVINGS_PERCENT)
    }
}

#[derive(Debug)]
pub(crate) struct AdaptiveDictionarySampler {
    columns: Vec<ColumnSample>,
    sampled_rows: usize,
}

impl AdaptiveDictionarySampler {
    pub(crate) fn new(schema: &RowSchema) -> Self {
        Self {
            columns: schema
                .fields
                .iter()
                .map(|field| ColumnSample::new(field.ty.clone()))
                .collect(),
            sampled_rows: 0,
        }
    }

    pub(crate) fn observe(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.is_complete() {
            return Ok(());
        }
        let rows = batch.num_rows().min(SAMPLE_ROWS - self.sampled_rows);
        for (column_index, column) in self.columns.iter_mut().enumerate() {
            column.observe(batch, column_index, rows)?;
        }
        self.sampled_rows += rows;
        Ok(())
    }

    pub(crate) fn is_complete(&self) -> bool {
        self.sampled_rows == SAMPLE_ROWS
    }

    pub(crate) fn dictionary_columns(&self) -> Vec<bool> {
        self.columns
            .iter()
            .map(ColumnSample::dictionary_is_beneficial)
            .collect()
    }
}

fn sample_value(ty: &FieldType, array: &dyn Array, row: usize) -> Result<(SampleValue, u64)> {
    macro_rules! primitive {
        ($array_ty:ty, $variant:ident, $bytes:expr) => {{
            let values = array.as_any().downcast_ref::<$array_ty>().ok_or_else(|| {
                CodecError::InvalidState(format!(
                    "adaptive dictionary sampler expected {}, got {}",
                    stringify!($array_ty),
                    array.data_type()
                ))
            })?;
            (SampleValue::$variant(values.value(row)), $bytes)
        }};
    }

    Ok(match ty {
        FieldType::Boolean => primitive!(BooleanArray, Boolean, 1),
        FieldType::TinyInt => primitive!(Int8Array, TinyInt, 4),
        FieldType::SmallInt => primitive!(Int16Array, SmallInt, 4),
        FieldType::Int => primitive!(Int32Array, Int, 4),
        FieldType::BigInt => primitive!(Int64Array, BigInt, 8),
        FieldType::Float => {
            let values = downcast::<Float32Array>(array)?;
            (SampleValue::Float(values.value(row).to_bits()), 4)
        }
        FieldType::Double => {
            let values = downcast::<Float64Array>(array)?;
            (SampleValue::Double(values.value(row).to_bits()), 8)
        }
        FieldType::Date => primitive!(Date32Array, Date, 4),
        FieldType::String => {
            let values = downcast::<StringArray>(array)?;
            let value = values.value(row).as_bytes();
            (
                SampleValue::String(value.to_vec()),
                4_u64.saturating_add(value.len() as u64),
            )
        }
        FieldType::Binary => {
            let values = downcast::<BinaryArray>(array)?;
            let value = values.value(row);
            (
                SampleValue::Binary(value.to_vec()),
                4_u64.saturating_add(value.len() as u64),
            )
        }
        FieldType::Decimal { precision, .. } => {
            let values = downcast::<Decimal128Array>(array)?;
            (
                SampleValue::Decimal(values.value(row)),
                decimal_length_from_precision(*precision) as u64,
            )
        }
    })
}

fn downcast<T: 'static>(array: &dyn Array) -> Result<&T> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        CodecError::InvalidState(format!(
            "adaptive dictionary sampler got unexpected Arrow type {}",
            array.data_type()
        ))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
        Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, RecordBatch, StringArray,
    };

    use super::AdaptiveDictionarySampler;
    use crate::{Field, FieldType, RowSchema};

    fn decisions(names: (&str, &str)) -> Vec<bool> {
        let schema = RowSchema {
            fields: vec![
                Field {
                    name: names.0.into(),
                    ty: FieldType::Int,
                    nullable: true,
                },
                Field {
                    name: names.1.into(),
                    ty: FieldType::String,
                    nullable: true,
                },
            ],
        };
        let batch = RecordBatch::try_new(
            Arc::new(schema.to_arrow()),
            vec![
                Arc::new(Int32Array::from_iter(
                    (0..2_000).map(|row| (row % 11 != 0).then_some(row % 4)),
                )) as ArrayRef,
                Arc::new(StringArray::from_iter((0..2_000).map(|row| {
                    (row % 13 != 0).then_some(format!("unique-value-{row}"))
                }))) as ArrayRef,
            ],
        )
        .unwrap();
        let mut sampler = AdaptiveDictionarySampler::new(&schema);
        sampler.observe(&batch).unwrap();
        sampler.dictionary_columns()
    }

    #[test]
    fn decisions_depend_on_values_and_types_not_field_names() {
        assert_eq!(
            decisions(("low_cardinality", "high_cardinality")),
            vec![true, false]
        );
        assert_eq!(decisions(("l_orderkey", "l_returnflag")), vec![true, false]);
    }

    #[test]
    fn all_null_columns_do_not_enable_dictionaries() {
        let schema = RowSchema {
            fields: vec![Field {
                name: "anything".into(),
                ty: FieldType::Int,
                nullable: true,
            }],
        };
        let batch = RecordBatch::try_new(
            Arc::new(schema.to_arrow()),
            vec![Arc::new(Int32Array::from(vec![None, None, None])) as ArrayRef],
        )
        .unwrap();
        let mut sampler = AdaptiveDictionarySampler::new(&schema);
        sampler.observe(&batch).unwrap();
        assert_eq!(sampler.dictionary_columns(), vec![false]);
    }

    #[test]
    fn nullable_low_cardinality_values_cover_every_supported_type() {
        let types = vec![
            FieldType::Boolean,
            FieldType::TinyInt,
            FieldType::SmallInt,
            FieldType::Int,
            FieldType::BigInt,
            FieldType::Float,
            FieldType::Double,
            FieldType::Date,
            FieldType::String,
            FieldType::Binary,
            FieldType::Decimal {
                precision: 15,
                scale: 2,
            },
        ];
        let schema = RowSchema {
            fields: types
                .into_iter()
                .enumerate()
                .map(|(index, ty)| Field {
                    name: format!("arbitrary_{index}"),
                    ty,
                    nullable: true,
                })
                .collect(),
        };
        let present = |row: usize| !row.is_multiple_of(7);
        let binaries: Vec<Option<Vec<u8>>> = (0..128)
            .map(|row| present(row).then(|| vec![b'a' + (row % 4) as u8]))
            .collect();
        let decimal = Decimal128Array::from_iter(
            (0..128).map(|row| present(row).then_some((row % 4) as i128 * 100)),
        )
        .with_precision_and_scale(15, 2)
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(schema.to_arrow()),
            vec![
                Arc::new(BooleanArray::from_iter(
                    (0..128).map(|row| present(row).then_some(row % 2 == 0)),
                )) as ArrayRef,
                Arc::new(Int8Array::from_iter(
                    (0..128).map(|row| present(row).then_some((row % 4) as i8)),
                )),
                Arc::new(Int16Array::from_iter(
                    (0..128).map(|row| present(row).then_some((row % 4) as i16)),
                )),
                Arc::new(Int32Array::from_iter(
                    (0..128).map(|row| present(row).then_some((row % 4) as i32)),
                )),
                Arc::new(Int64Array::from_iter(
                    (0..128).map(|row| present(row).then_some((row % 4) as i64)),
                )),
                Arc::new(Float32Array::from_iter(
                    (0..128).map(|row| present(row).then_some((row % 4) as f32 + 0.5)),
                )),
                Arc::new(Float64Array::from_iter(
                    (0..128).map(|row| present(row).then_some((row % 4) as f64 + 0.25)),
                )),
                Arc::new(Date32Array::from_iter(
                    (0..128).map(|row| present(row).then_some(20_000 + (row % 4) as i32)),
                )),
                Arc::new(StringArray::from_iter(
                    (0..128).map(|row| present(row).then_some(format!("s{}", row % 4))),
                )),
                Arc::new(BinaryArray::from_iter(
                    binaries.iter().map(|value| value.as_deref()),
                )),
                Arc::new(decimal),
            ],
        )
        .unwrap();
        let mut sampler = AdaptiveDictionarySampler::new(&schema);
        sampler.observe(&batch).unwrap();
        assert_eq!(
            sampler.dictionary_columns(),
            vec![false, true, true, true, true, true, true, true, true, true, true]
        );
    }
}
