#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# https://github.com/ClickHouse/ClickHouse/issues/143811
# `initializeAggregation`, `arrayReduce` and `arrayReduceInRanges` leaked the states created so far when the arena failed
# to allocate the next one.
# `covarPopMatrix` allocates its state outside the arena. The memory limits are swept, so some of the queries fail in
# the arena and others in `create`. A leak reports only at process exit, so the queries run in a short-lived
# `clickhouse-local` and the leak reports in its own sanitizer log are counted. The count is 0 on a build without a
# leak sanitizer, so one reference matches every build.
queries=""
for function in \
    "initializeAggregation('covarPopMatrixState', number, number + 1)" \
    "arrayReduce('covarPopMatrixState', [number], [number + 1])"
do
    for limit in $(seq 1000000 50000 6000000); do
        queries+="SELECT $function FROM numbers(10000)
            SETTINGS max_memory_usage = $limit, max_untracked_memory = 1, max_threads = 1, max_block_size = 10000 FORMAT Null;"
    done
done
# `arrayReduceInRanges` creates a state per 64 elements of a range at least, so it needs long arrays.
for limit in $(seq 1000000 5000 3000000); do
    queries+="SELECT arrayReduceInRanges('covarPopMatrixState', [(1, 65536)], range(65536), range(65536))
        SETTINGS max_memory_usage = $limit, max_untracked_memory = 1, max_threads = 1, max_block_size = 10000 FORMAT Null;"
done

log="${CLICKHOUSE_TMP}/06300_${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -f "$log"*

o="log_path=$log"
ASAN_OPTIONS="${ASAN_OPTIONS:+$ASAN_OPTIONS:}$o" MSAN_OPTIONS="${MSAN_OPTIONS:+$MSAN_OPTIONS:}$o" \
TSAN_OPTIONS="${TSAN_OPTIONS:+$TSAN_OPTIONS:}$o" UBSAN_OPTIONS="${UBSAN_OPTIONS:+$UBSAN_OPTIONS:}$o" \
    $CLICKHOUSE_LOCAL --ignore-error --query "$queries" 2>&1 | grep -o 'MEMORY_LIMIT_EXCEEDED' | uniq

cat "$log"* 2>/dev/null | grep -c 'detected memory leaks' || true
rm -f "$log"*
