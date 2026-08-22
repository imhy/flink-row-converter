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
- `java`: Flink source and Sink v2 adapter, local-job driver, self-contained
  MiniCluster tests, SF1 Failsafe test, and SF10 benchmark driver.

The Flink source and sink each run at parallelism 1. A `rebalance()` edge keeps
them as separate vertices so row serialization and buffer ownership are tested
over a real network edge while the environment parallelism remains 2.

## Prerequisites

This project is validated against Flink commit
`fd5060787f8964f18e1e262e5a039e510a063fad` (`2.4-SNAPSHOT`). Install the local
artifacts once:

```bash
cd ../flink
./mvnw -pl flink-clients,flink-table/flink-table-type-utils -am \
  -DskipTests -Dfast -Pskip-webui-build install
```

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
  -Dflink.row.e2e.input=/absolute/path/data/tpch_sf1/lineitem.parquet \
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
java \
  -Dflink.row.jni.path="$(cd .. && pwd)/target/release/libflink_row_jni.so" \
  -cp "target/classes:$FRC_RUNTIME_CP" \
  io.flinkrow.converter.E2eBench \
  /absolute/path/data/tpch_sf10/lineitem.parquet \
  target/e2e/lineitem-sf10-output.parquet \
  ../benchmark-sf10.properties \
  --lean 0
```

`--lean` disables Java and Rust payload checksums only inside the timed job.
The driver still requires exactly 59,986,052 rows and runs the independent
logical comparator after timing. Use `--validation` for the checksum-enabled
diagnostic mode. The final numeric argument is the warm-up count.

Run the same page pipeline without Flink for a lean baseline:

```bash
../target/release/examples/parquet_roundtrip \
  /absolute/path/data/tpch_sf10/lineitem.parquet \
  target/e2e/lineitem-sf10-rust-baseline.parquet \
  --lean
```

## Recorded SF1/SF10 validation (2026-08-22)

Environment: Intel Core i5-10210U, 4 cores/8 threads, 15 GiB RAM, Linux
7.0.0-29-generic, Java 21.0.11, Rust/Cargo 1.96.0, Flink 2.4-SNAPSHOT at
the pinned commit, and `tpchgen-cli 2.0.2`. The reported SF10 Flink pass used
one full warm-up; the Rust pass followed full-file validation runs on the same
machine.

Generator artifacts:

| Scale | Rows | Bytes | SHA-256 |
|---|---:|---:|---|
| SF1 | 6,001,215 | 231,669,547 | `9db7306657d760dc164cff2b41486bf7707467324f4bfb5fa50bbd8d6b22e0df` |
| SF10 | 59,986,052 | 2,546,772,208 | `a4a56781986b0134c5c55639157af69022f7e374877d80cd595beca3bc86b94f` |

SF1 validation passed all four checksum comparisons with unsigned checksum
`463504044500503342`, 135 pages, and 1,080,876,768 row-payload bytes. The
independent comparator checked all 6,001,215 rows.

SF10 lean results (8 MiB pages, 1,346 pages, 10,804,510,400 payload bytes):

| Path | Timed duration | Rows/s | Peak RSS | Post-run logical comparison |
|---|---:|---:|---:|---:|
| Flink local source → network edge → sink | 136.856 s | 438,315 | 715,419,648 B | 59,986,052 rows |
| Sequential Rust page pipeline | 129.291 s | 463,961 | 128,335,872 B | 59,986,052 rows |

The Flink report also records 29.821 s native source fill time, 101.404 s source
collect time, 2.872 s sink copy time, 78.226 s sink JNI/write time, and 64.851 s
for the untimed comparator. Timed input and uncompressed payload throughput were
17.747 MiB/s and 75.291 MiB/s. It pins 1,024-row Arrow read batches and Parquet
59.2 defaults (uncompressed output, 1,048,576-row maximum row groups).
Machine-readable values are in
`benchmark-sf10.properties`.
