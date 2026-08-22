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

//! Differential tests against Java golden fixtures produced by
//! `flink-row-converter/java` (`FixtureGenerator`, normative path:
//! `RowDataSerializer.toBinaryRow()`).
//!
//! For every `<case>.schema` / `<case>.page` pair in `tests/fixtures/`:
//! 1. parse the schema descriptor into a `RowSchema`,
//! 2. assert the codec fingerprint equals the page-header fingerprint,
//! 3. decode the golden page (must succeed; row count must match),
//! 4. re-encode the decoded batch into a page of exactly the golden capacity
//!    and assert byte-identical output (encoder parity with Flink),
//! 5. decode the re-encoded page again and assert logical batch equality.

use std::fs;
use std::path::{Path, PathBuf};

use flink_row_core::{FlinkRowCodec, RowSchema};

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn header_u32(page: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(page[off..off + 4].try_into().unwrap())
}

fn header_u64(page: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(page[off..off + 8].try_into().unwrap())
}

#[test]
fn differential_against_java_fixtures() {
    let dir = fixtures_dir();
    assert!(
        dir.is_dir(),
        "fixtures directory {} is missing; run the Java FixtureGenerator first",
        dir.display()
    );

    let mut cases: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| {
            let p = e.unwrap().path();
            (p.extension().and_then(|s| s.to_str()) == Some("schema")).then_some(p)
        })
        .collect();
    cases.sort();
    assert!(
        !cases.is_empty(),
        "no fixture cases found in {}",
        dir.display()
    );

    for schema_path in &cases {
        let name = schema_path
            .file_stem()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let page_path = schema_path.with_extension("page");
        let schema_text = fs::read_to_string(schema_path).unwrap();
        let golden = fs::read(&page_path).unwrap();

        let schema = RowSchema::parse_descriptor(&schema_text).unwrap();
        let codec = FlinkRowCodec::new(schema)
            .unwrap_or_else(|e| panic!("case {name}: codec creation failed: {e}"));

        // 2. fingerprint parity between the ported Java FNV-1a and Rust.
        let header_fingerprint = header_u64(&golden, 24);
        assert_eq!(
            codec.schema_fingerprint(),
            header_fingerprint,
            "case {name}: fingerprint mismatch"
        );

        // 3. decode the golden page.
        let decoded = codec
            .decode_page(&golden)
            .unwrap_or_else(|e| panic!("case {name}: golden page failed to decode: {e}"));
        let row_count = header_u32(&golden, 12) as usize;
        assert_eq!(decoded.num_rows(), row_count, "case {name}: row count");

        // 4. re-encode into a page of exactly the golden capacity; the result
        // must be byte-identical (encoder parity with toBinaryRow).
        let mut page = vec![0u8; golden.len()];
        let n = codec
            .encode_batch(&decoded, &mut page)
            .unwrap_or_else(|e| panic!("case {name}: re-encode failed: {e}"));
        assert_eq!(n, row_count, "case {name}: not all rows re-encoded");
        if page != golden {
            let first_diff = (0..golden.len()).find(|&i| page[i] != golden[i]).unwrap();
            panic!(
                "case {name}: re-encoded page differs from golden at byte {first_diff} \
                 (rust {:#04x}, java {:#04x})",
                page[first_diff], golden[first_diff]
            );
        }

        // 5. decode -> re-encode -> decode: logical equality.
        let decoded2 = codec.decode_page(&page).unwrap();
        assert_eq!(
            decoded, decoded2,
            "case {name}: batches not logically equal"
        );

        println!(
            "case {name}: {row_count} rows, {} bytes, byte-parity OK",
            golden.len()
        );
    }
}
