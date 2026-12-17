#!/bin/sh
# This script requires Bash. Re-enter through Bash even when a caller uses
# `sh scripts/ci_linux_local.sh` (which would otherwise reject pipefail).
if [ -z "${BASH_VERSION:-}" ]; then
    if command -v bash >/dev/null 2>&1; then
        exec bash "$0" "$@"
    fi
    printf '%s\n' 'ci_linux_local.sh: Bash is required but was not found in PATH.' >&2
    exit 127
fi
# Run the Linux correctness gates locally without depending on GitHub Actions.
# Usage:
#   bash scripts/ci_linux_local.sh
#   BUILD_JOBS=4 CTEST_JOBS=2 bash scripts/ci_linux_local.sh
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

BUILD_JOBS="${BUILD_JOBS:-2}"
CTEST_JOBS="${CTEST_JOBS:-1}"
OUT="${LSM_CI_OUT:-$ROOT/out/ci-linux-local}"
RELEASE_BUILD="$OUT/build-release"
TSAN_BUILD="$OUT/build-tsan"
LOG_DIR="$OUT/logs"
mkdir -p "$LOG_DIR"

run() {
    local name="$1"
    shift
    echo
    echo "===== $name ====="
    "$@" 2>&1 | tee "$LOG_DIR/$name.log"
}

echo "Repository: $ROOT"
echo "Host: $(uname -srm)"
echo "Compiler: $(c++ --version | head -n 1)"
echo "CMake: $(cmake --version | head -n 1)"
echo "Build jobs: $BUILD_JOBS; CTest jobs: $CTEST_JOBS"

# Full Release build and complete regression suite. data_integrity is registered
# as a CTest test and is also run directly below to make its result unmistakable.
# Rule 9: each compile starts from an empty build directory.
rm -rf "$RELEASE_BUILD" "$TSAN_BUILD"
run configure-release cmake -S "$ROOT" -B "$RELEASE_BUILD" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_EXPORT_COMPILE_COMMANDS=ON
run build-release cmake --build "$RELEASE_BUILD" --parallel "$BUILD_JOBS"
run ctest-release ctest --test-dir "$RELEASE_BUILD" \
    --output-on-failure --parallel "$CTEST_JOBS"
run data-integrity "$RELEASE_BUILD/lsm_data_integrity"

mkdir -p "$OUT/tune"
run tune-quick "$RELEASE_BUILD/lsm_tune" --mode quick \
    --db-root "$OUT/tune/db" --out "$OUT/tune/result.json"
run soak-profile "$RELEASE_BUILD/lsm_soak" --seconds 2 --keys 128 \
    --threads 4 --read-pct 20 --sample-secs 1 \
    --dir "$OUT/soak-profile" --profile

# ThreadSanitizer is a separate build: it must never be mixed with ASan/UBSan.
run configure-tsan cmake -S "$ROOT" -B "$TSAN_BUILD" \
    -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_CXX_FLAGS="-fsanitize=thread -fno-omit-frame-pointer -g -O1" \
    -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=thread"
run build-tsan cmake --build "$TSAN_BUILD" \
    --target lsm_mpsc_queue_test lsm_bench_mt lsm_data_integrity \
    --parallel "$BUILD_JOBS"

export TSAN_OPTIONS="${TSAN_OPTIONS:-halt_on_error=1:second_deadlock_stack=1}"
run tsan-mpsc "$TSAN_BUILD/lsm_mpsc_queue_test"
run tsan-concurrent-write "$TSAN_BUILD/lsm_bench_mt" \
    4 20000 10000 0 "$OUT/tsan-db" 1
run tsan-data-integrity "$TSAN_BUILD/lsm_data_integrity"

echo
echo "Linux correctness gates passed. Logs: $LOG_DIR"
