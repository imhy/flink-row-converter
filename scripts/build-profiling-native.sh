#!/usr/bin/env bash
set -euo pipefail

FRC_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FRC_REPO_DIR="$(cd "$FRC_SCRIPT_DIR/.." && pwd)"

cd "$FRC_REPO_DIR"
RUSTFLAGS="${RUSTFLAGS:-} -C force-frame-pointers=yes" \
  cargo build --profile profiling -p flink-row-jni
