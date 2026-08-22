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

#![cfg(feature = "parquet")]

use std::fs::File;
use std::sync::Arc;

use arrow_array::{Date32Array, Decimal128Array, Int32Array, Int64Array, RecordBatch, StringArray};
use flink_row_core::parquet_pipeline::{
    compare_parquet_files, DictionaryPolicy, FillStatus, ParquetRowSink, ParquetRowSource,
    ReaderOptions, WriterOptions,
};
use flink_row_core::{FlinkRowCodec, KernelMode, PageBuilder, RowSchema};
use parquet::arrow::ArrowWriter;
use parquet::file::reader::{FileReader, SerializedFileReader};
use tempfile::tempdir;

fn lineitem_batch(rows: usize) -> RecordBatch {
    let schema = Arc::new(RowSchema::lineitem().to_arrow());
    let i64s = || {
        Arc::new(Int64Array::from_iter_values(
            (0..rows).map(|i| i as i64 + 1),
        )) as _
    };
    let i32s = || {
        Arc::new(Int32Array::from_iter_values(
            (0..rows).map(|i| (i % 7) as i32 + 1),
        )) as _
    };
    let decimal = || {
        Arc::new(
            Decimal128Array::from_iter_values((0..rows).map(|i| (i as i128 + 1) * 100))
                .with_precision_and_scale(15, 2)
                .unwrap(),
        ) as _
    };
    let strings = |prefix: &'static str| {
        Arc::new(StringArray::from_iter_values(
            (0..rows).map(move |i| format!("{prefix}-{i}")),
        )) as _
    };
    let dates = || {
        Arc::new(Date32Array::from_iter_values(
            (0..rows).map(|i| 19_000 + i as i32),
        )) as _
    };
    RecordBatch::try_new(
        schema,
        vec![
            i64s(),
            i64s(),
            i64s(),
            i32s(),
            decimal(),
            decimal(),
            decimal(),
            decimal(),
            strings("R"),
            strings("O"),
            dates(),
            dates(),
            dates(),
            strings("DELIVER"),
            strings("AIR"),
            strings("a deterministic lineitem comment long enough to be external"),
        ],
    )
    .unwrap()
}

fn write_input(path: &std::path::Path, rows: usize) {
    let batch = lineitem_batch(rows);
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[test]
fn descriptor_is_strict_and_round_trips_lineitem() {
    let schema = RowSchema::lineitem();
    assert_eq!(
        RowSchema::parse_descriptor(&schema.descriptor()).unwrap(),
        schema
    );
    assert!(RowSchema::parse_descriptor("arity=1\nx,bigint,false\ny,int,false\n").is_err());
    assert!(RowSchema::parse_descriptor("arity=2\nx,bigint,false\nx,int,false\n").is_err());
    assert!(
        RowSchema::parse_descriptor("arity=1\nx,decimal(15,2),false\n")
            .unwrap()
            .fields[0]
            .ty
            == flink_row_core::FieldType::Decimal {
                precision: 15,
                scale: 2
            }
    );
}

#[test]
fn page_builder_appends_multiple_batches_before_one_commit() {
    let schema = RowSchema::lineitem();
    let codec = FlinkRowCodec::new(schema).unwrap();
    let first = lineitem_batch(2);
    let second = lineitem_batch(3);
    let mut page = vec![0u8; 64 * 1024];
    let mut builder = PageBuilder::new(&codec, &mut page).unwrap();
    assert_eq!(builder.append_batch(&first, 0).unwrap(), 2);
    assert_eq!(builder.append_batch(&second, 0).unwrap(), 3);
    let built = builder.finish().unwrap();
    assert_eq!(built.row_count, 5);
    let (_, payloads) = flink_row_core::page::row_payloads(
        &page[..built.used_bytes],
        codec.fixed_part_bytes(),
        codec.schema_fingerprint(),
    )
    .unwrap();
    assert_eq!(
        built.payload_bytes,
        payloads.iter().map(|payload| payload.len() as u64).sum()
    );
    assert_eq!(codec.decode_page(&page).unwrap().num_rows(), 5);
}

#[test]
fn streaming_source_sink_handles_batch_and_page_boundaries() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("input.parquet");
    let output = dir.path().join("output.parquet");
    write_input(&input, 2_050);

    let mut source = ParquetRowSource::open(&input, true).unwrap();
    let mut sink = ParquetRowSink::create(&output, source.schema(), true).unwrap();
    let mut page = vec![0u8; 16 * 1024];
    let mut saw_partial_final = false;
    loop {
        match source.fill_page(&mut page).unwrap() {
            FillStatus::PageReady {
                row_count,
                used_bytes,
            } => {
                assert!(row_count > 0);
                saw_partial_final |= used_bytes < page.len();
                sink.write_page(&page[..used_bytes]).unwrap();
            }
            FillStatus::Eof => break,
            FillStatus::RowTooLarge { required_bytes } => {
                panic!("unexpected required capacity {required_bytes}")
            }
        }
    }
    let source_checksum = source.checksum().unwrap();
    let source_stats = source.stats().clone();
    let sink_stats = sink.close().unwrap();
    assert!(source_stats.input_batches >= 3);
    assert!(source_stats.pages > 1);
    assert!(saw_partial_final);
    assert_eq!(source_stats.rows, 2_050);
    assert_eq!(source_stats.rows, sink_stats.rows);
    assert_eq!(source_stats.payload_bytes, sink_stats.payload_bytes);
    assert_eq!(Some(source_checksum), sink_stats.checksum);
    assert_eq!(compare_parquet_files(&input, &output).unwrap().rows, 2_050);
}

#[test]
fn configured_reader_and_writer_options_change_physical_batching() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("input.parquet");
    let output = dir.path().join("output.parquet");
    write_input(&input, 2_050);

    let mut source = ParquetRowSource::open_with_options(
        &input,
        false,
        ReaderOptions {
            batch_rows: 2_048,
            kernel_mode: KernelMode::Scalar,
        },
    )
    .unwrap();
    let mut sink = ParquetRowSink::create_with_options(
        &output,
        source.schema(),
        false,
        WriterOptions {
            batch_rows: 8_192,
            max_row_group_rows: 1_000,
            max_row_group_bytes: 0,
            dictionary_policy: DictionaryPolicy::Off,
            kernel_mode: KernelMode::Scalar,
        },
    )
    .unwrap();
    let mut page = vec![0u8; 1024 * 1024];
    loop {
        match source.fill_page(&mut page).unwrap() {
            FillStatus::PageReady { used_bytes, .. } => {
                sink.write_page(&page[..used_bytes]).unwrap()
            }
            FillStatus::Eof => break,
            FillStatus::RowTooLarge { required_bytes } => {
                panic!("unexpected required capacity {required_bytes}")
            }
        }
    }
    assert_eq!(source.stats().input_batches, 2);
    sink.close().unwrap();
    assert_eq!(compare_parquet_files(&input, &output).unwrap().rows, 2_050);

    let reader = SerializedFileReader::new(File::open(&output).unwrap()).unwrap();
    assert_eq!(reader.metadata().num_row_groups(), 3);
    for row_group in reader.metadata().row_groups() {
        for column in row_group.columns() {
            assert!(!column
                .encodings()
                .any(|encoding| format!("{encoding:?}").contains("DICTIONARY")));
        }
    }
}

#[test]
fn adaptive_dictionary_writer_preserves_rows_and_selects_by_sampled_values() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("input.parquet");
    let output = dir.path().join("output.parquet");
    write_input(&input, 2_050);

    let mut source = ParquetRowSource::open(&input, false).unwrap();
    let mut sink = ParquetRowSink::create_with_options(
        &output,
        source.schema(),
        false,
        WriterOptions {
            dictionary_policy: DictionaryPolicy::Adaptive,
            ..WriterOptions::default()
        },
    )
    .unwrap();
    let mut page = vec![0u8; 1024 * 1024];
    loop {
        match source.fill_page(&mut page).unwrap() {
            FillStatus::PageReady { used_bytes, .. } => {
                sink.write_page(&page[..used_bytes]).unwrap()
            }
            FillStatus::Eof => break,
            FillStatus::RowTooLarge { required_bytes } => {
                panic!("unexpected required capacity {required_bytes}")
            }
        }
    }
    sink.close().unwrap();
    assert_eq!(compare_parquet_files(&input, &output).unwrap().rows, 2_050);

    let reader = SerializedFileReader::new(File::open(&output).unwrap()).unwrap();
    let row_group = &reader.metadata().row_groups()[0];
    let uses_dictionary = |name: &str| {
        row_group
            .columns()
            .iter()
            .find(|column| column.column_path().string() == name)
            .unwrap()
            .encodings()
            .any(|encoding| format!("{encoding:?}").contains("DICTIONARY"))
    };
    assert!(!uses_dictionary("l_orderkey"));
    assert!(uses_dictionary("l_linenumber"));
    assert!(!uses_dictionary("l_comment"));
}

#[test]
fn row_too_large_reports_exact_capacity_and_writer_is_poisoned() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("input.parquet");
    let output = dir.path().join("output.parquet");
    write_input(&input, 1);
    let mut source = ParquetRowSource::open(&input, false).unwrap();
    let mut tiny = vec![0u8; 40];
    let required = match source.fill_page(&mut tiny).unwrap() {
        FillStatus::RowTooLarge { required_bytes } => required_bytes,
        status => panic!("expected RowTooLarge, got {status:?}"),
    };
    assert!(required > tiny.len());
    let mut exact = vec![0u8; required];
    let used = match source.fill_page(&mut exact).unwrap() {
        FillStatus::PageReady {
            row_count: 1,
            used_bytes,
        } => used_bytes,
        status => panic!("expected one row, got {status:?}"),
    };
    assert_eq!(used, required);

    let mut sink = ParquetRowSink::create(&output, source.schema(), false).unwrap();
    exact[0] = 0;
    assert!(sink.write_page(&exact).is_err());
    assert!(sink
        .write_page(&exact)
        .unwrap_err()
        .to_string()
        .contains("poisoned"));
    assert!(sink
        .close()
        .unwrap_err()
        .to_string()
        .contains("first failure"));
}
