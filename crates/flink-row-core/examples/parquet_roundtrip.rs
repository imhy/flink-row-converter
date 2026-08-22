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

use std::time::Instant;

use flink_row_core::parquet_pipeline::{
    compare_parquet_files, FillStatus, ParquetRowSink, ParquetRowSource,
};

const PAGE_BYTES: usize = 8 * 1024 * 1024;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 || args.len() > 4 {
        eprintln!(
            "usage: {} <input.parquet> <output.parquet> [--lean]",
            args[0]
        );
        std::process::exit(2);
    }
    let validation = args.get(3).is_none_or(|value| value != "--lean");
    let started = Instant::now();
    let mut source = ParquetRowSource::open(&args[1], validation)?;
    let mut sink = ParquetRowSink::create(&args[2], source.schema(), validation)?;
    let mut page = vec![0u8; PAGE_BYTES];
    loop {
        match source.fill_page(&mut page)? {
            FillStatus::PageReady { used_bytes, .. } => sink.write_page(&page[..used_bytes])?,
            FillStatus::Eof => break,
            FillStatus::RowTooLarge { required_bytes } => {
                return Err(format!(
                    "lineitem row requires {required_bytes} bytes; fixed page is {PAGE_BYTES}"
                )
                .into())
            }
        }
    }
    let source_checksum = validation.then(|| source.checksum()).transpose()?;
    let reader_stats = source.stats().clone();
    let writer_stats = sink.close()?;
    let timed = started.elapsed();
    if reader_stats.rows != writer_stats.rows
        || reader_stats.pages != writer_stats.pages
        || reader_stats.payload_bytes != writer_stats.payload_bytes
        || source_checksum != writer_stats.checksum
    {
        return Err("reader and writer statistics differ".into());
    }
    let comparison = compare_parquet_files(&args[1], &args[2])?;
    println!(
        "OK rows={} pages={} payloadBytes={} inputBatches={} elapsedMillis={} rowsPerSecond={:.2} validation={} compareRows={}",
        reader_stats.rows,
        reader_stats.pages,
        reader_stats.payload_bytes,
        reader_stats.input_batches,
        timed.as_millis(),
        reader_stats.rows as f64 / timed.as_secs_f64(),
        validation,
        comparison.rows
    );
    Ok(())
}
