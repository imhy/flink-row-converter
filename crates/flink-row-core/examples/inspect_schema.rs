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

use std::collections::BTreeSet;

use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::FileReader;

use flink_row_core::RowSchema;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 || args.len() > 3 {
        return Err(format!("usage: {} <parquet> [expected-rows]", args[0]).into());
    }
    let path = &args[1];
    let f = std::fs::File::open(path)?;
    let r = parquet::file::reader::SerializedFileReader::new(f).unwrap();
    let md = r.metadata();
    let rows = md.file_metadata().num_rows();
    if let Some(expected) = args.get(2) {
        let expected: i64 = expected.parse()?;
        if rows != expected {
            return Err(format!("metadata rows {rows} != expected {expected}").into());
        }
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path)?)?;
    RowSchema::from_arrow(builder.schema())?.validate_lineitem()?;
    println!("rows: {rows}");
    let s = md.file_metadata().schema_descr();
    for (column_index, c) in s.columns().iter().enumerate() {
        let encodings: BTreeSet<String> = md
            .row_groups()
            .iter()
            .flat_map(|row_group| row_group.columns()[column_index].encodings())
            .map(|encoding| format!("{encoding:?}"))
            .collect();
        println!(
            "{:<16} phys={:?} logical={:?} converted={:?} encodings={}",
            c.name(),
            c.physical_type(),
            c.logical_type_ref(),
            c.converted_type(),
            encodings.into_iter().collect::<Vec<_>>().join(",")
        );
    }
    Ok(())
}
