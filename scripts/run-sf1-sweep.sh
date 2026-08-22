#!/usr/bin/env bash

# Copyright 2026 Sergey Sokolov
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
JAVA_DIR="$PROJECT_DIR/java"
RESULT_DIR="$JAVA_DIR/target/e2e/sf1-sweep"
NATIVE_LIB="$PROJECT_DIR/target/release/libflink_row_jni.so"
RUNTIME_CP="$(tr -d '\n' < "$JAVA_DIR/target/runtime-classpath.txt")"

mkdir -p "$RESULT_DIR"

run_case() {
    local name="$1"
    shift
    echo "[sf1-sweep] $name $*"
    (
        cd "$JAVA_DIR"
        java \
            -Dflink.row.jni.path="$NATIVE_LIB" \
            -cp "target/classes:$RUNTIME_CP" \
            io.flinkrow.converter.E2eBench \
            ../data/tpch_sf1/lineitem.parquet \
            "target/e2e/sf1-sweep/$name.parquet" \
            "target/e2e/sf1-sweep/$name.properties" \
            --lean 0 --expected-rows 6001215 --kernel scalar "$@"
    )
}

case "${1:-all}" in
    all)
        # Hold the original 8 MiB configuration constant for one-variable
        # sweeps; the accepted product default is now 1 MiB.
        run_case baseline-8m --page-bytes 8388608
        run_case reader-8192 --page-bytes 8388608 --reader-batch-rows 8192
        run_case reader-32768 --page-bytes 8388608 --reader-batch-rows 32768
        run_case writer-8192 --page-bytes 8388608 --writer-batch-rows 8192
        run_case writer-32768 --page-bytes 8388608 --writer-batch-rows 32768
        run_case page-1m --page-bytes 1048576
        run_case page-4m --page-bytes 4194304
        run_case page-16m --page-bytes 16777216
        run_case rowgroup-128m \
            --page-bytes 8388608 \
            --max-row-group-rows 2147483647 \
            --max-row-group-bytes 134217728
        run_case rowgroup-both \
            --page-bytes 8388608 \
            --max-row-group-bytes 134217728
        run_case dictionary-off --page-bytes 8388608 --dictionary-policy off
        run_case dictionary-adaptive --page-bytes 8388608 --dictionary-policy adaptive
        ;;
    confirm)
        run_case confirm-baseline-8m-1 --page-bytes 8388608
        run_case confirm-baseline-8m-2 --page-bytes 8388608
        run_case confirm-page-1m-1 --page-bytes 1048576
        run_case confirm-page-1m-2 --page-bytes 1048576
        run_case confirm-dictionary-off-1 --dictionary-policy off
        run_case confirm-dictionary-off-2 --dictionary-policy off
        ;;
    read-ahead)
        run_case read-ahead-1 --page-bytes 1048576 --read-ahead true
        run_case read-ahead-2 --page-bytes 1048576 --read-ahead true
        run_case read-ahead-3 --page-bytes 1048576 --read-ahead true
        ;;
    read-ahead-more)
        run_case read-ahead-4 --page-bytes 1048576 --read-ahead true
        run_case read-ahead-5 --page-bytes 1048576 --read-ahead true
        run_case read-ahead-6 --page-bytes 1048576 --read-ahead true
        ;;
    *)
        echo "usage: $0 [all|confirm|read-ahead|read-ahead-more]" >&2
        exit 2
        ;;
esac
