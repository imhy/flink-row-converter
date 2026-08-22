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
  append-capable 8 MiB pages, stateful Parquet reader/writer, checksums, and an
  independent logical comparator.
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
`tpchgen-cli 2.0.2`. Both reported SF10 paths ran in fresh JVMs with one full
warm-up, environment parallelism 2, source/sink parallelism 1, object reuse,
a rebalance network edge, 1,024-row read batches, and uncompressed output.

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
| Flink + JNI/Rust pages | 113.964 s | 526,360 | 763,490,304 B | 3,817,257,539 | 59,986,052 rows |

Against pure Flink Java, the JNI path completed 24.17% sooner, delivered 31.87%
more rows/s, and reduced peak RSS by 53.76%. Its timed input throughput was
21.312 MiB/s versus 16.161 MiB/s. The untimed comparators took 34.950 s for JNI
and 38.089 s for Java.

The output byte counts are not equivalent: Flink Java writes compact decimals as
`FIXED_LEN_BYTE_ARRAY` with 128 MiB row groups, while the JNI writer preserves
the input's `INT64` decimal representation and caps row groups at 1,048,576
rows. Both outputs are required/non-nullable, uncompressed, and logically equal,
but part of the JNI throughput advantage reflects writing 27.0% fewer bytes.
The JNI run used 1,346 8 MiB pages carrying 10,804,510,400 row-payload bytes and
records 32.454 s native source fill, 78.438 s source collect, 2.476 s sink copy,
and 61.605 s sink JNI/write time. Machine-readable results are in
`benchmark-sf10-java.properties` and `benchmark-sf10.properties`.
