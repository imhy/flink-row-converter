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

use flink_row_core::parquet_pipeline::compare_parquet_files;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args();
    let program = args.next().unwrap_or_else(|| "parquet_compare".into());
    let left = args.next().unwrap_or_else(|| {
        eprintln!("usage: {program} <left.parquet> <right.parquet>");
        std::process::exit(2);
    });
    let right = args.next().unwrap_or_else(|| {
        eprintln!("usage: {program} <left.parquet> <right.parquet>");
        std::process::exit(2);
    });
    if args.next().is_some() {
        eprintln!("usage: {program} <left.parquet> <right.parquet>");
        std::process::exit(2);
    }
    let stats = compare_parquet_files(&left, &right)?;
    println!(
        "OK rows={} leftBatches={} rightBatches={} left={} right={}",
        stats.rows, stats.left_batches, stats.right_batches, left, right
    );
    Ok(())
}
