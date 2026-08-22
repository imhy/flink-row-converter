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

# Flink + JNI SF10 Hot-Path Optimization Plan

Date: 2026-08-22

## Scope and constraints

Optimize the existing Apache Flink 2.3.0 + JNI/Rust TPC-H `lineitem`
benchmark without changing its correctness contract:

- input remains `data/tpch_sf10/lineitem.parquet` with 59,986,052 rows;
- source and sink remain parallelism 1 with a real `rebalance()` network edge;
- the timed path remains lean, followed by the independent logical comparator;
- the Java baseline remains pure Flink Java;
- the implementation must not depend on Iceberg or `native-bench`;
- async-profiler is an optional external profiling tool, never a runtime
  dependency of the converter.

Every codec optimization must remain schema- and data-generic within the
supported `RowSchema` contract. TPC-H `lineitem` is the end-to-end workload,
not permission to hard-code its requiredness, field order, value distribution,
string lengths, or row shape. Each optimized path must retain a generic
fallback where needed and pass differential tests over nullable/required mixes,
null-free and null-heavy data, all supported physical types, boundary string
lengths, page tails, and malformed inputs before its benchmark result is
accepted.

The Iceberg row-page design and `native-bench` profiling support are reference
material only. Any small profiler API classes reused in this repository must be
vendored with their upstream Apache-2.0 notices rather than linked to
`native-bench`.

## Current baseline

Unprofiled SF10 results after one full warm-up in a fresh JVM:

| Path | Wall time | Rows/s | Peak RSS | Output bytes |
|---|---:|---:|---:|---:|
| Pure Flink Java | 150.288 s | 399,141 | 1,651,064,832 | 5,227,425,001 |
| Flink + JNI/Rust | 113.964 s | 526,360 | 763,490,304 | 3,817,257,539 |

The JNI path is already 24.17% faster than Java and uses 53.76% less peak RSS.
The output sizes are not directly comparable because the writers use different
decimal physical encodings and row-group policies.

The JNI report records:

| Phase counter | Time | Meaning |
|---|---:|---|
| native source fill | 32.454 s | Parquet decode plus Arrow-to-row-page encode |
| source collect | 78.438 s | per-row Flink collect, serialization, network, and backpressure |
| sink page copy | 2.476 s | received `BinaryRowData` copied into the Java-owned page |
| sink JNI/write | 61.605 s | page validation, row-to-Arrow transpose, and Parquet write |

These are task-thread counters and overlap; they must not be added together or
treated as wall-time percentages. In particular, source collect includes time
blocked behind the sink.

The 8 MiB page carries about 44,566 rows and 180.1 row-payload bytes per row on
average. There are only 2,693 data JNI calls for the complete run, about 22,278
rows per call. JNI transition cost is therefore not the first optimization
target.

## Profile evidence

A 50-second steady-state async-profiler 4.4 CPU capture was attached after the
warm-up and after the measured output opened. It collected 56,199 samples with
Java and symbolized Rust/native frames. The complete profiled run passed the
59,986,052-row comparator. It took 122.243 s, 7.3% longer than the recorded
unprofiled run, so profiles are for attribution only; acceptance numbers must
always come from profiler-off runs.

Top self-CPU frames:

| Self CPU | Frame | Interpretation |
|---:|---|---|
| 16.01% | `FlinkRowCodec::decode_page` | required-field validation and fixed-width row-to-column gathers |
| 7.36% | `parquet::util::interner::Interner::intern` | dictionary construction, including high-cardinality columns |
| 7.17% | `__memmove_avx_unaligned_erms` | mixed variable-value, network, staging, and Parquet copies |
| 4.94% | `FlinkRowCodec::decode_bytes` | two-pass string offset validation and payload copies |
| 4.54% | Java sink `payloadBytes` | redundant row-header scan for statistics |
| 4.02% | Rust `page::row_payloads` | page scan repeated before `decode_page` validates it again |
| 3.34% | `FlinkRowCodec::encode_row` | Arrow-to-BinaryRow source transpose |
| 3.01% | `Unsafe.checkOffset` | Java memory/network operations |
| 2.81% | Parquet `ColumnValueEncoderImpl::write_slice` | column write batching |
| 2.56% | `__memcmp_avx2_movbe` | primarily dictionary comparisons |
| 2.44% | Java source `payloadBytes` | redundant row-header scan for statistics |
| 2.40% | Snappy decompression | input Parquet decoding |
| 1.72% | `FlinkRowCodec::row_size` | per-row variable-size pass before source encoding |
| 1.29% | Flink `RowDataSerializer.toBinaryRow` | network serialization boundary |
| 1.18% | `Col::is_null` | generic nullable dispatch on an all-required schema |

Of the samples attributed to copy/arraycopy callees, 33.6% came from Rust
`decode_bytes`, 12.3% from Flink network output serialization, 10.5% from
network input deserialization, 10.1% from Rust `encode_bytes`, 9.0% from
Parquet offset-buffer construction, and 4.3% from Java sink staging. This is a
reason to remove passes and copies before attempting to make libc copies faster.

The flamegraph is locally available at
`java/target/profiles/sf10-jni-cpu.html`; the associated report is
`java/target/profiles/sf10-jni-profile-report.properties`. Both are ignored
diagnostic artifacts.

## Optimization sequence

### Phase 0 — make profiling repeatable

Add converter-local profiling support modeled on the useful parts of
`native-bench`, without depending on that project:

1. Load async-profiler as an idle agent with
   `-agentpath:/home/svs/app/async-profiler-4.4-5fbbaf2-linux-x64/lib/libasyncProfiler.so`.
2. Add `--profile off|async-cpu|async-alloc|native-mem` and a profile output
   option to `E2eBench`.
3. Start recording after all warm-ups and immediately before the measured
   `E2eJob.run`; stop immediately after it returns and before the comparator.
4. Treat profiler response strings as possible failures, verify that the output
   file exists and is non-trivial, and record profile status in the properties
   report. A profile failure must not invalidate an otherwise valid timing run.
5. Use CPU at a 1 ms interval for focused investigations, Java allocation for
   heap pressure, and native-memory sampling in a separate run. Never combine a
   profile with a final timing result.
6. Add a converter-local top-frame/caller report tool or request collapsed
   async-profiler output. Do not call scripts from `native-bench`.
7. Keep the normal release artifact portable. If line-level native attribution
   is needed, add a separate profiling Cargo profile inheriting release with
   line tables and frame pointers; do not enable global `target-cpu=native`.

For unprofiled runs also capture:

```text
perf stat -e task-clock,cycles,instructions,branches,branch-misses,cache-misses,context-switches
```

Record CPU governor/frequency and use at least three fresh forks after one
warm-up. Report median, min/max, and coefficient of variation.

### Phase 1 — remove redundant full-page scans

This is the first implementation phase because it is low risk and directly
accounts for roughly 11% of sampled CPU across Java and Rust scan helpers.

1. In Java sink `write`, add each row's known `size` directly to the page and
   total payload counters. In `flushPage`, reuse that value for both the local
   statistic and Flink metric. Remove both calls to `payloadBytes`.
2. Extend `PageBuilder`/`PageBuildResult` to track payload bytes while rows are
   appended. In lean source mode, do not call `row_payloads` after `finish`.
3. Publish cumulative native reader rows/pages/payload bytes once at EOF, or
   return page statistics with the fill status, so Java source does not rescan
   every row header in `payloadBytes`.
4. Introduce an internal `ValidatedPage` containing the parsed header, row
   slices/offsets, row count, payload bytes, and optional checksum state.
   `ParquetRowSink::write_page` validates once and passes this object into the
   transpose. Remove the current `row_payloads` followed by a second complete
   validation in `decode_page`.
5. Lean mode may skip checksums, but it must still validate the page envelope,
   row bounds, flags, padding, schema fingerprint, row kind, and required-null
   contract exactly once before dereferencing row-relative offsets.

Required tests: malformed/truncated page corpus, padding/flags/fingerprint
failures, validation checksums, SF1 exact comparison, and SF10 exact comparison.

### Phase 2 — tune existing reader and Parquet writer before rewriting kernels

Run one-variable-at-a-time sweeps, followed by a combined confirmation run:

| Knob | Values |
|---|---|
| Parquet reader batch rows | 1K, 8K, 32K |
| Parquet writer batch rows | 1K, 8K, 32K |
| row-page bytes | 1, 4, 8, 16 MiB |
| maximum row group | current 1,048,576 rows; 128 MiB byte limit; both limits |
| dictionary policy | default; all off; schema/data-generic adaptive prototype |

The reader and writer both currently use 1,024-row batches. One 8 MiB page
contains about 44K rows, so the source crosses roughly 44 Arrow batches per
page and the writer repeatedly handles 1K chunks. Batch-size tuning is likely a
higher-value first experiment than increasing the row-page size merely to reduce
already-negligible JNI calls.

Any selective dictionary experiment must derive its decision from generic
per-column statistics or an explicit caller-supplied policy. It must not match
TPC-H field names. The decision must be based on wall time,
`Interner::intern`/`memcmp` samples, output bytes, encodings, and peak memory. A
faster result that greatly inflates the file must be reported as a trade-off,
not an unconditional win.

### Phase 3 — specialize the scalar row-to-Arrow decoder

The current generic decoder repeats work that can be compiled once for any
supported schema:

1. Compile required/null-word masks and nullable-field metadata for arbitrary
   schemas; do not add a `lineitem`-specific decoder.
2. During one row-major pass, validate `RowKind::INSERT`, validate every
   required null bit, and transpose nullable physical null bits into per-column
   Arrow validity buffers.
3. Required fields naturally use `NullBuffer::None`. Nullable fields build and
   retain their exact Arrow validity, including mixed and null-heavy inputs;
   the buffer may be elided only when Arrow semantics prove the whole column is
   valid. Do not use the all-required `lineitem` layout as the optimization.
4. Cache the Arrow schema `Arc` in `FlinkRowCodec` instead of rebuilding it for
   every page.
5. Reuse page scratch storage for row offsets, variable references, offsets, and
   builders where ownership allows it. Record reallocations so reuse is proven,
   not assumed.
6. Decode all variable columns in a tiled pass: validate lengths/references and
   compute exact capacities, then copy into pre-sized buffers. Preserve the
   two-phase safety rule but avoid unrelated repeated row traversals.
7. Add Criterion benchmarks for the actual SF1/SF10 lineitem page shape and
   separate fixed-width, short-string, and long-string fixtures.

The scalar implementation remains the correctness oracle for every later SIMD
kernel.

### Phase 4 — specialize the Arrow-to-row source encoder

The source side is smaller than the sink bottleneck but still has avoidable
generic work:

1. Compile required and nullable encoder operations per field so arbitrary
   schemas avoid runtime enum dispatch without changing null semantics.
2. Restrict `row_size` to variable-width length accounting. Do not range-check
   each compact decimal once in `row_size` and again in `encode_row`; validate it
   once in a batch/encode pass.
3. Precompute row sizes and a prefix sum for each Arrow batch so the page cutoff
   is found without repeating type dispatch.
4. Replace whole-record zeroing with precise zeroing of row flags, null words,
   unused fixed bytes, variable padding, and record padding only after byte
   parity tests prove every required slot is overwritten.
5. Benchmark a schema-compiled scalar kernel against the generic plan across
   multiple schemas and data shapes, then confirm it on `lineitem`. Keep the
   generic path as the correctness/fallback implementation.

Do not optimize Snappy decompression by changing the input file: both benchmark
paths must continue to read the same generated Parquet artifact.

### Phase 5 — AVX2 only for field groups that benefit

Follow the Iceberg design's SIMD constraints:

1. Add runtime dispatch once at codec construction: `scalar|auto|avx2` for
   x86-64. Keep the ordinary artifact runnable on CPUs without AVX2.
2. Start with fixed-width row-to-column gathers and schema-compiled null-word
   checks that preserve arbitrary nullable/required combinations.
   Use tiles of 32, 64, 128, 256, and 512 rows; 128 is a hypothesis, not a
   contract.
3. Keep variable string payload copying on optimized libc routines unless a
   benchmark proves a different kernel wins. The profile shows the first win is
   removing copies/passes, not replacing `memmove`.
4. Treat Arrow-to-row as a separate problem: AVX2 helps gather more naturally
   than reverse strided scatter. First compare a tiled scalar source encoder;
   only add SIMD if its isolated and end-to-end results justify it.
5. Keep AVX-512 experimental and out of the MVP optimization target.
6. Forced scalar and forced AVX2 must produce byte-identical pages and logically
   identical Arrow arrays, including every scalar tail length.

Collect cycles, instructions, branch misses, cache misses, cycles/value by field
group, and achieved memory bandwidth. A Criterion win is insufficient unless
the unprofiled SF10 Flink job also improves.

### Phase 6 — bounded pipelining only after single-thread costs fall

Do not add extra pages or threads merely to reduce JNI frequency.

After Phases 1–5, re-profile. If source fill remains exposed rather than hidden
by sink backpressure, evaluate a two-page native read-ahead pipeline that fills
page N+1 while Flink synchronously collects page N. It must have bounded memory,
explicit cancellation, deterministic join/free behavior, and no native retention
of a page after Java releases it.

Do not initially background the sink JNI call: Java sink staging is only 2.476 s
against 61.605 s in native sink work, so overlapping those two phases has a low
upper bound. Parallelizing the transpose itself is a later experiment and must
account for competition with the source and Flink network threads on a four-core
machine.

## Measurement and acceptance matrix

Every accepted optimization must run:

1. Rust unit/differential/fuzz tests for page safety and scalar parity across a
   generated schema/data matrix (required/nullable mixes, null density, every
   supported type, variable-width boundaries, and non-tile-aligned tails).
2. Java unit tests and SF1 MiniCluster exact logical comparison.
3. SF10 exact 59,986,052-row comparison.
4. Three profiler-off SF10 forks with one warm-up each.
5. A focused async-CPU rerun to prove the intended hotspot shrank rather than
   moved into an unmeasured phase.

Record for every candidate:

- wall time, rows/s, input MiB/s, and payload MiB/s;
- median and run dispersion;
- source fill/collect and sink copy/JNI timers;
- pages, rows/page, JNI calls, and batch sizes;
- peak RSS, Java allocation/GC, and native allocation profile;
- CPU cycles/instructions/branches/cache misses;
- Parquet output bytes, row groups, page counts, physical encodings, and footer
  metadata;
- logical comparator result.

Reject a change that gains conversion microbenchmark throughput but regresses
unprofiled end-to-end SF10 time, correctness, bounded memory, or materially
worsens p99 page latency. Do not compare a profiled candidate against an
unprofiled baseline.

## Priority and expected decision points

1. **P0:** timed-scope CPU/allocation/native-memory profiling support.
2. **P1:** eliminate Java/Rust duplicate page scans.
3. **P2:** 8K/32K batch and dictionary/row-group sweeps.
4. **P3:** schema-generic scalar sink decoder fast path.
5. **P4:** schema-generic scalar source encoder fast path.
6. **P5:** AVX2 fixed-width gather and bitmap kernels.
7. **P6:** bounded two-page read-ahead only if a new profile justifies it.

A useful stretch target is a median SF10 time below 100 s (over 600K rows/s)
without exceeding the current approximately 0.8 GiB RSS envelope or weakening
logical/page validation. This is a target for the combined phases, not a promised
SIMD multiplier.

## Implementation outcome

Implemented and measured on 2026-08-22:

- timed-scope CPU/allocation/native-memory modes, a separate profiling Cargo
  profile, and converter-local top-frame/caller analysis;
- one validated-page sink flow and removal of both Java payload rescans;
- configurable reader/writer batches, 1/4/8/16 MiB pages, row-group byte/row
  limits, and generic default/off dictionary policies;
- schema-generic row-major null validation/transposition, cached Arrow schema,
  tiled variable-reference validation, batch preparation/prefix sizing, and
  precise encoder zeroing;
- runtime `scalar|auto|avx2` selection with mixed-nullability/tail parity and
  Criterion shapes for `lineitem`, fixed-width, short-string, and long-string
  data;
- bounded two-page read-ahead with cancellation and deterministic join/free.

Measurement decisions:

- 1 MiB pages won the repeated SF1 sweep without changing output size;
- `auto` selects scalar because forced AVX2 lost on the `lineitem` and variable
  shapes (12.902 ms scalar versus 13.208 ms AVX2 for `lineitem`);
- read-ahead remains off because it regressed SF10 to 101.342 s through CPU
  competition even though it improved SF1;
- dictionaries remain enabled because disabling them grew SF1 output 2.21x;
- the name-based selective-dictionary prototype was replaced by a bounded
  value/type-driven sampler that never consults field names; it remains outside
  the accepted default until benchmarked;
- accepted SF10 profiler-off forks were 94.696, 94.736, and 99.968 seconds,
  median 94.736 seconds, 633,192 rows/s, CV 2.57%, with exact comparison of all
  59,986,052 rows in every fork.

## Generality validation gates

The optimized codec is gated independently of the `lineitem` E2E workload:

| Optimization | Arbitrary-data correctness gate | Result |
|---|---|---|
| Compiled required/null masks and one row-major transpose | A generated 22-column schema contains required and nullable instances of all 11 supported types. It runs with null-free, all-null, 50%, and sparse nullable columns at 0/1/7/8/9/127/128/129/257 rows. Required-bit corruption is injected across every null-bitmap word through arity 121. | Pass |
| Arrow validity construction | Every generated round trip compares the complete `RecordBatch` and each column's null count. Nullable nulls therefore require and verify real Arrow validity; only all-valid columns may use Arrow's valid-buffer elision. | Pass |
| Tiled variable-reference preparation | String and binary values cover 0/1/6/7/8/9/31/96-byte lengths, mixed nulls, tile tails, invalid inline markers, offsets into the fixed region, and out-of-row references. | Pass |
| Batch row-size/prefix preparation and page cutoff | The generated all-type batch is split across multiple 4 KiB pages and each decoded slice is compared with the corresponding input slice. Exact too-large capacity and multi-batch page commit tests also pass. | Pass |
| Precise encoder zeroing | The complete generated matrix is encoded into both zero-filled and dirty `0xa5` pages and compared byte-for-byte through `usedBytes`; Java golden fixtures remain byte-identical. | Pass |
| AVX2 fixed-width gather | Forced scalar and AVX2 decode the same generated pages to identical arrays for all supported types, null densities, and scalar tails. The AVX2-only gathered types are therefore checked together with scalar fallbacks. | Pass, performance rejected |
| Page-scan consolidation | The malformed-page corpus still rejects envelope, flags, padding, fingerprint, RowKind, required-null, and variable-reference corruption; SF1 and all three SF10 forks pass exact comparison. | Pass |
| Reader/writer/page/dictionary knobs | Every sweep case performs exact SF1 comparison. `default` and `off` remain available, while `adaptive` samples exact per-column values and selects dictionaries from an estimated-size rule independent of names. The sampler is tested with nullable, renamed arbitrary schemas; the accepted 1 MiB default passes all SF10 comparisons. | Pass; adaptive performance pending |
| Two-page read-ahead | The Java lifecycle test verifies two source pages plus one sink page are allocated/freed and compares checksums/results. SF1 exact comparison passes; SF10 performance regresses, so the feature remains off. | Correct but rejected by performance |

The Parquet source/sink still intentionally enforce the MVP `lineitem` schema
at their external boundary. That is the product scope, not a codec fast path:
the row-page codec and all optimized kernels use only compiled `RowSchema`
metadata and contain no TPC-H field-name or nullability special case.
