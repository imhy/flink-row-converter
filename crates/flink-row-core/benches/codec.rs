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

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Date32Array, Decimal128Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use flink_row_core::schema::Field;
use flink_row_core::{FieldType, FlinkRowCodec, KernelMode, RowSchema};

fn lineitem_batch(rows: usize) -> (RowSchema, RecordBatch) {
    let schema = RowSchema::lineitem();
    let i64s = || {
        Arc::new(Int64Array::from_iter_values(
            (0..rows).map(|row| row as i64 + 1),
        )) as ArrayRef
    };
    let i32s = || {
        Arc::new(Int32Array::from_iter_values(
            (0..rows).map(|row| row as i32 % 50 + 1),
        )) as ArrayRef
    };
    let decimal = || {
        Arc::new(
            Decimal128Array::from_iter_values((0..rows).map(|row| row as i128 * 100 + 1))
                .with_precision_and_scale(15, 2)
                .unwrap(),
        ) as ArrayRef
    };
    let strings = |prefix: &'static str, width: usize| {
        Arc::new(StringArray::from_iter_values(
            (0..rows).map(move |row| format!("{prefix}-{row:0width$}")),
        )) as ArrayRef
    };
    let dates = || {
        Arc::new(Date32Array::from_iter_values(
            (0..rows).map(|row| 19_000 + row as i32 % 2_000),
        )) as ArrayRef
    };
    let batch = RecordBatch::try_new(
        Arc::new(schema.to_arrow()),
        vec![
            i64s(),
            i64s(),
            i64s(),
            i32s(),
            decimal(),
            decimal(),
            decimal(),
            decimal(),
            strings("R", 1),
            strings("O", 1),
            dates(),
            dates(),
            dates(),
            strings("DELIVER", 2),
            strings("AIR", 2),
            strings("lineitem-comment", 24),
        ],
    )
    .unwrap();
    (schema, batch)
}

fn shaped_batch(rows: usize, string_len: Option<usize>) -> (RowSchema, RecordBatch) {
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for field_index in 0..8 {
        let nullable = field_index % 2 == 0;
        fields.push(Field {
            name: format!("i{field_index}"),
            ty: FieldType::Int,
            nullable,
        });
        let values: Vec<Option<i32>> = (0..rows)
            .map(|row| {
                if nullable && row % 4 == 0 {
                    None
                } else {
                    Some((row + field_index) as i32)
                }
            })
            .collect();
        columns.push(Arc::new(Int32Array::from(values)) as ArrayRef);
    }
    if let Some(len) = string_len {
        fields.push(Field {
            name: "s".into(),
            ty: FieldType::String,
            nullable: true,
        });
        let value = "x".repeat(len);
        columns.push(Arc::new(StringArray::from_iter(
            (0..rows).map(|row| (row % 5 != 0).then_some(value.as_str())),
        )) as ArrayRef);
    }
    let schema = RowSchema { fields };
    let batch = RecordBatch::try_new(Arc::new(schema.to_arrow()), columns).unwrap();
    (schema, batch)
}

fn bench_shape(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    name: &str,
    schema: RowSchema,
    batch: RecordBatch,
) {
    let scalar = FlinkRowCodec::new_with_kernel_mode(schema.clone(), KernelMode::Scalar).unwrap();
    let avx2 = FlinkRowCodec::new_with_kernel_mode(schema, KernelMode::Avx2).ok();
    let mut page = vec![0u8; 8 * 1024 * 1024];
    assert_eq!(
        scalar.encode_batch(&batch, &mut page).unwrap(),
        batch.num_rows()
    );
    let used = flink_row_core::page::inspect_page(&page)
        .unwrap()
        .used_bytes;
    group.throughput(Throughput::Elements(batch.num_rows() as u64));
    group.bench_with_input(
        BenchmarkId::new("decode_scalar", name),
        &used,
        |b, &used| b.iter(|| black_box(scalar.decode_page(black_box(&page[..used])).unwrap())),
    );
    if let Some(avx2) = avx2 {
        group.bench_with_input(BenchmarkId::new("decode_avx2", name), &used, |b, &used| {
            b.iter(|| black_box(avx2.decode_page(black_box(&page[..used])).unwrap()))
        });
    }
    group.bench_function(BenchmarkId::new("encode", name), |b| {
        b.iter(|| {
            black_box(
                scalar
                    .encode_batch(black_box(&batch), black_box(&mut page))
                    .unwrap(),
            )
        })
    });
}

fn codec_benchmarks(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("row_page");
    let (schema, batch) = lineitem_batch(32_768);
    bench_shape(&mut group, "lineitem", schema, batch);
    for (name, string_len) in [
        ("fixed_nullable", None),
        ("short_string", Some(7)),
        ("long_string", Some(96)),
    ] {
        let (schema, batch) = shaped_batch(32_768, string_len);
        bench_shape(&mut group, name, schema, batch);
    }
    group.finish();
}

criterion_group!(benches, codec_benchmarks);
criterion_main!(benches);
