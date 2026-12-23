#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# https://github.com/ClickHouse/ClickHouse/issues/143811
# `initializeAggregation`, `arrayReduce` and `arrayReduceInRanges` leaked the states created so far when the arena failed
# to allocate the next one.
# `covarPopMatrix` allocates its state outside the arena. The memory limits are swept, so some of the queries fail in
# the arena and others in `create`. A leak reports only at process exit, so each sweep runs in a short-lived
# `clickhouse-local` and the leak reports in its own sanitizer log are counted. The count is 0 on a build without a
# leak sanitizer, so one reference matches every build.
log="${CLICKHOUSE_TMP}/06300_${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -f "$log"*

# Prints the error codes and the exit code of the sweep, so an unexpected error or a crash of `clickhouse-local` fails
# the test.
function sweep()
{
    local name=$1 query=$2 first=$3 step=$4 last=$5
    local queries="" limit
    for limit in $(seq "$first" "$step" "$last"); do
        queries+="SELECT $query
            SETTINGS max_memory_usage = $limit, max_untracked_memory = 1, max_threads = 1, max_block_size = 10000 FORMAT Null;"
    done

    local o="log_path=$log"
    echo -n "$name: "
    ASAN_OPTIONS="${ASAN_OPTIONS:+$ASAN_OPTIONS:}$o" MSAN_OPTIONS="${MSAN_OPTIONS:+$MSAN_OPTIONS:}$o" \
    TSAN_OPTIONS="${TSAN_OPTIONS:+$TSAN_OPTIONS:}$o" UBSAN_OPTIONS="${UBSAN_OPTIONS:+$UBSAN_OPTIONS:}$o" \
        $CLICKHOUSE_LOCAL --ignore-error --query "$queries" 2>&1 | grep -o 'Code: [0-9]*' | sort -u | tr '\n' ' '
    echo "exit code ${PIPESTATUS[0]}"
}

sweep initializeAggregation "initializeAggregation('covarPopMatrixState', number, number + 1) FROM numbers(10000)" \
    1000000 50000 6000000
sweep arrayReduce "arrayReduce('covarPopMatrixState', [number], [number + 1]) FROM numbers(10000)" 1000000 50000 6000000
# `arrayReduceInRanges` creates a state per 64 elements of a range at least, so it needs long arrays.
sweep arrayReduceInRanges "arrayReduceInRanges('covarPopMatrixState', [(1, 65536)], range(65536), range(65536))" \
    1000000 5000 3000000

cat "$log"* 2>/dev/null | grep -c 'detected memory leaks' || true
rm -f "$log"*
