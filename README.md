<!--
Copyright 2026 Sergey Sokolov

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# flink-row-converter

Standalone MVP for reading a TPC-H `lineitem` Parquet file into Flink
`BinaryRowData` and writing it back to Parquet through a Rust/Arrow JNI bridge.
It has no table-format library, catalog, or sibling-project dependency.

The supported data contract is deliberately narrow: the 16 required `lineitem`
columns in generator order, using `BIGINT`, `INT`, `DECIMAL(15,2)`, `STRING`,
and `DATE`, with `RowKind.INSERT` only. The runtime target is little-endian
Linux with Java 21.

## Components

- `crates/flink-row-core`: strict schema descriptor, Arrow/BinaryRow codec,
  append-capable configurable pages (1 MiB default), stateful Parquet
  reader/writer, checksums, and an independent logical comparator.
- `crates/flink-row-jni`: panic-safe JNI surface and synchronized generated-ID
  handle registry. Native pointers are never exposed as handles.
- `java`: JNI source and Sink v2 adapter, native Flink Java Parquet baseline,
  local-job drivers, self-contained MiniCluster tests, SF1 Failsafe test, and
  SF10 benchmark drivers.

The Flink source and sink each run at parallelism 1. A `rebalance()` edge keeps
them as separate vertices so row serialization and buffer ownership are tested
over a real network edge while the environment parallelism remains 2.

## Prerequisites

This project is validated against the published Apache Flink 2.3.0 release.
Maven resolves all Flink artifacts from Maven Central; no Flink source checkout
or locally installed snapshot is required.

Rust/Cargo, Maven, Java 21, and `tpchgen-cli` 2.0.2 must be on `PATH`.

## Generate lineitem directly

Generation is an explicit developer step and is never run by normal builds or
tests:

```bash
cargo install --locked tpchgen-cli --version 2.0.2

tpchgen-cli \
  --scale-factor 1 \
  --tables=lineitem \
  --format=parquet \
  --parquet-compression=SNAPPY \
  --parquet-row-group-bytes=7340032 \
  --output-dir data/tpch_sf1

tpchgen-cli \
  --scale-factor 10 \
  --tables=lineitem \
  --format=parquet \
  --parquet-compression=SNAPPY \
  --parquet-row-group-bytes=7340032 \
  --output-dir data/tpch_sf10
```

Expected metadata row counts are 6,001,215 for SF1 and 59,986,052 for SF10.
The native reader rejects any name, order, type, logical-type, or requiredness
drift before constructing the Flink job.

## Build and self-contained tests

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test -p flink-row-core --no-default-features --lib --tests
cargo bench -p flink-row-core --bench codec --no-run
./scripts/check-license-headers.py

cd java
mvn test
```

`mvn test` builds the release JNI library automatically. Its small Parquet
fixture is created during the test itself. It covers JNI failures and double
close, the separate-vertex job graph, deterministic page lifetime, and local
MiniCluster runs with Flink object reuse both disabled and enabled.

## SF1 acceptance profile

The profile is explicit and fails if the input is missing:

```bash
cd java
mvn -Pe2e \
  -Dflink.row.e2e.input=../data/tpch_sf1/lineitem.parquet \
  verify
```

It requires exactly 6,001,215 source and sink rows, equality of the Java source,
Rust reader, Java sink, and Rust writer FNV-1a-64 checksums, and a full untimed
logical comparison by the Rust `parquet_compare` utility.

## SF10 benchmark

Build the application and a normal forked-JVM runtime classpath:

```bash
cargo build --release -p flink-row-core --examples
cd java
mvn -DskipTests package
mvn dependency:build-classpath \
  -Dmdep.includeScope=runtime \
  -Dmdep.outputFile=target/runtime-classpath.txt

FRC_RUNTIME_CP="$(tr -d '\n' < target/runtime-classpath.txt)"

# Run the pure Flink Java baseline first.
java \
  -cp "target/classes:$FRC_RUNTIME_CP" \
  io.flinkrow.converter.PureJavaBench \
  ../data/tpch_sf10/lineitem.parquet \
  target/e2e/lineitem-sf10-java-output \
  ../benchmark-sf10-java.properties \
  1

# Then run the JNI implementation in a fresh JVM.
java \
  -Dflink.row.jni.path="$(cd .. && pwd)/target/release/libflink_row_jni.so" \
  -cp "target/classes:$FRC_RUNTIME_CP" \
  io.flinkrow.converter.E2eBench \
  ../data/tpch_sf10/lineitem.parquet \
  target/e2e/lineitem-sf10-output.parquet \
  ../benchmark-sf10.properties \
  --lean 1
```

`--lean` disables Java and Rust payload checksums only inside the timed job.
The driver still requires exactly 59,986,052 rows and runs the independent
logical comparator after timing. Use `--validation` for the checksum-enabled
diagnostic mode. The final numeric argument is the warm-up count. The pure-Java
baseline uses Flink's vectorized `ParquetColumnarRowInputFormat` and
`ParquetRowDataBuilder`/`FileSink`, with no JNI or Rust in its timed job.

The optimized defaults use 1 MiB pages, 1,024-row reader/writer batches,
default Parquet dictionaries, the portable scalar kernel selected by `auto`,
and synchronous source fill. Benchmark-only overrides support:

```text
--reader-batch-rows N
--writer-batch-rows N
--page-bytes N
--max-row-group-rows N
--max-row-group-bytes N
--dictionary-policy default|off|adaptive
--kernel scalar|auto|avx2
--read-ahead true|false
```

These are schema-generic implementations, not `lineitem` shortcuts. Tests cover
required and nullable instances of every supported type across null-free,
all-null, dense, and sparse validity patterns; variable-width boundaries;
malformed pages; reused-page byte parity; null-bitmap word boundaries; and
scalar versus AVX2 tails. Nullable data builds real Arrow validity state;
validity is elided only for required or provably all-valid columns. `lineitem`
remains the end-to-end workload, not a codec specialization.

The experimental `adaptive` dictionary policy buffers and samples at most the
first 65,536 rows before opening the Parquet writer. For every supported
column, it measures exact distinct values and estimates dictionary-value plus
index bytes against plain-value bytes. Dictionary encoding is enabled only
when the estimate saves at least 20%; booleans, all-null samples, and
variable-width columns whose distinct sample exceeds the bounded 8 MiB tracked
value-byte budget remain non-dictionary. The rule uses column ordinals, Arrow
types, nulls, and values only. Field and table names never participate, and all
buffered rows are written through the ordinary Arrow/Parquet path.

### Profiling the measured job

Build the symbolized profiling library without changing the portable release
artifact, load async-profiler as an idle external agent, and select a mode:

```bash
../scripts/build-profiling-native.sh

java \
  -agentpath:/home/svs/app/async-profiler-4.4-5fbbaf2-linux-x64/lib/libasyncProfiler.so \
  -Dflink.row.jni.path="$(cd .. && pwd)/target/profiling/libflink_row_jni.so" \
  -cp "target/classes:$FRC_RUNTIME_CP" \
  io.flinkrow.converter.E2eBench \
  ../data/tpch_sf10/lineitem.parquet \
  target/e2e/profile-output.parquet \
  target/profiles/profile.properties \
  --lean 1 --profile async-cpu \
  --profile-out target/profiles/cpu.html

../scripts/flame-top.py --top 30 target/profiles/cpu.html
../scripts/flame-top.py --callers 'memmove|memcpy' target/profiles/cpu.html
```

Other modes are `async-alloc` and `native-mem`. Recording starts after all
warm-ups and stops before the independent comparator. Profile failures are
reported but do not invalidate an otherwise correct timing run. Profiles are
for attribution only. For counter diagnostics around an unprofiled fork, use:

```bash
perf stat \
  -e task-clock,cycles,instructions,branches,branch-misses,cache-misses,context-switches \
  java ...
```

For an optional standalone-Rust diagnostic, run:

```bash
../target/release/examples/parquet_roundtrip \
  ../data/tpch_sf10/lineitem.parquet \
  target/e2e/lineitem-sf10-rust-baseline.parquet \
  --lean
```

## Recorded SF1/SF10 validation (2026-08-22)

Environment: Intel Core i5-10210U, 4 cores/8 threads, 15 GiB RAM, Linux
7.0.0-29-generic, Java 21.0.11, Rust/Cargo 1.96.0, Apache Flink 2.3.0, and
`tpchgen-cli 2.0.2`. Every SF10 fork ran in a fresh JVM with one full warm-up,
environment parallelism 2, source/sink parallelism 1, object reuse, a rebalance
network edge, 1,024-row read batches, and uncompressed output. The optimized
row below reports the median of three accepted forks; the two baselines are the
previously recorded single runs.

Generator artifacts:

| Scale | Rows | Bytes | SHA-256 |
|---|---:|---:|---|
| SF1 | 6,001,215 | 231,669,547 | `9db7306657d760dc164cff2b41486bf7707467324f4bfb5fa50bbd8d6b22e0df` |
| SF10 | 59,986,052 | 2,546,772,208 | `a4a56781986b0134c5c55639157af69022f7e374877d80cd595beca3bc86b94f` |

SF1 validation passed all four checksum comparisons with unsigned checksum
`463504044500503342`, 135 pages, and 1,080,876,768 row-payload bytes. The
independent comparator checked all 6,001,215 rows.

SF10 lean results:

| Path | Timed duration | Rows/s | Peak RSS | Output bytes | Logical comparison |
|---|---:|---:|---:|---:|---:|
| Pure Flink Java Parquet | 150.288 s | 399,141 | 1,651,064,832 B | 5,227,425,001 | 59,986,052 rows |
| Original Flink + JNI/Rust pages | 113.964 s | 526,360 | 763,490,304 B | 3,817,257,539 | 59,986,052 rows |
| **Optimized Flink + JNI/Rust pages** | **94.736 s median** | **633,192** | **680,484,864 B median** | **3,817,332,509** | **59,986,052 rows** |
| Adaptive-dictionary Flink + JNI/Rust pages | 90.651 s median | 661,725 | 688,984,064 B median | 4,094,168,135 | 59,986,052 rows |

Against pure Flink Java, the original JNI path completed 24.17% sooner and the
optimized median completed 36.96% sooner. The optimized path delivered 58.64%
more rows/s and reduced median peak RSS by 58.78% versus Java. The original JNI
timed input throughput was 21.312 MiB/s versus 16.161 MiB/s for Java; the
optimized median reached 25.648 MiB/s.

The output byte counts are not equivalent: Flink Java writes compact decimals as
`FIXED_LEN_BYTE_ARRAY` with 128 MiB row groups, while the JNI writer preserves
the input's `INT64` decimal representation and caps row groups at 1,048,576
rows. All four outputs are required/non-nullable, uncompressed, and logically
equal, but part of the JNI throughput advantage reflects writing fewer bytes.
That original JNI run used 1,346 8 MiB pages carrying 10,804,510,400
row-payload bytes and recorded 32.454 s native source fill, 78.438 s source
collect, 2.476 s sink copy, and 61.605 s sink JNI/write time.

## Optimized SF10 result (2026-08-22)

The accepted configuration uses the schema-generic scalar implementation,
1 MiB pages, default dictionaries, and no read-ahead. Three fresh profiler-off
JVM forks, each with one full warm-up and an exact 59,986,052-row comparison,
produced:

| Metric | Result |
|---|---:|
| Timed forks | 94.696 s, 94.736 s, 99.968 s |
| Median (min/max) | 94.736 s (94.696/99.968 s) |
| Runtime CV | 2.57% |
| Median throughput | 633,192 rows/s |
| Median peak RSS | 680,484,864 B |
| Output bytes | 3,817,332,509 |

The median is 16.87% faster than the previous 113.964 s JNI result and 36.96%
faster than the 150.288 s pure Flink Java baseline. Throughput is 58.64% above
Java, while median peak RSS is 58.78% below Java. Output size and logical data
remain unchanged relative to the previous JNI writer policy.

The main accepted changes remove Java payload rescans, validate/decode each
native page envelope once, transpose arbitrary-schema null state in one
row-major pass, prepare Arrow batches once across page boundaries, precisely
zero only unwritten row bytes, and use the measured 1 MiB page size.

### Adaptive dictionary SF10 experiment

The schema/data-generic `adaptive` policy was measured with Flink 2.3.0 using
the same input hash, 1 MiB pages, scalar kernel, and no read-ahead as the
accepted default. Three fresh profiler-off JVM forks, each with one full
warm-up and an exact comparison, produced:

| Metric | Adaptive result | Versus default dictionaries |
|---|---:|---:|
| Timed forks | 91.302 s, 90.651 s, 89.322 s | — |
| Median (min/max) | 90.651 s (89.322/91.302 s) | 4.31% faster |
| Runtime CV | 0.91% | lower than 2.57% |
| Median throughput | 661,725 rows/s | 4.51% higher |
| Median peak RSS | 688,984,064 B | 1.25% higher |
| Output bytes | 4,094,168,135 | 7.25% larger |
| Logical comparison | 59,986,052 rows in every fork | identical |

The sampled rule disabled dictionaries for `l_partkey`, `l_suppkey`,
`l_extendedprice`, and `l_comment`; all other columns retained dictionary
encoding. These choices came exclusively from sampled types, values, and
nulls—not column names. Against the previously recorded pure Flink Java
baseline, the adaptive median is 39.68% faster, delivers 65.79% more rows/s,
uses 58.27% less peak RSS, and writes 21.68% fewer bytes.

The adaptive policy remains opt-in. Its bounded prefix sample produced a
repeatable speed improvement, but the 7.25% storage regression shows that the
sample/size estimator did not represent full-SF10 dictionary reuse well enough
to replace default Parquet dictionaries.

Rejected/optional experiments remain explicit:

- forced AVX2 was slower than scalar on the 32,768-row `lineitem` Criterion
  shape (13.208 ms versus 12.902 ms), so `auto` selects scalar;
- two-page read-ahead helped SF1 but regressed SF10 to 101.342 s through CPU
  contention, so it remains disabled;
- disabling all dictionaries improved SF1 throughput but grew output from
  372 MB to 821 MB (2.21x), so it is exposed as a storage/speed trade-off and
  is not the default;
- 8K/32K reader/writer batches, larger pages, and the tested row-group changes
  did not beat the accepted configuration. The original name-based selective
  dictionary prototype was discarded; the replacement `adaptive` policy uses
  bounded per-column value statistics and remains an explicit speed/storage
  trade-off after SF10 measurement.

The optimized CPU reprofile is in the ignored local artifact
`java/target/profiles/opt-sf10-cpu.html`. The eliminated Java payload scans and
duplicate Rust page scan no longer appear; decoder self time fell from 16.01%
to 5.02%. The new leading frame is Parquet dictionary interning at 11.36%,
which is deliberately retained because disabling dictionaries more than doubles
the output size. Machine-readable accepted results are in
`benchmark-sf10-java.properties` and `benchmark-sf10.properties`.
