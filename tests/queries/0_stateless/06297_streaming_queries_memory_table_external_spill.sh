#!/usr/bin/env bash

# An unbounded stream from a `Memory` table never ends, so `DISTINCT` and `LIMIT BY` must not spill to disk:
# the external transforms emit the spilled rows only at the end of the input.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE memory_stream_spill (k UInt64) ENGINE = Memory;
    INSERT INTO memory_stream_spill SELECT number % 100 FROM numbers(1000);
"

echo "--- distinct"
$STREAMING_CLIENT -q "
    SELECT DISTINCT k FROM memory_stream_spill STREAM LIMIT 3
    SETTINGS max_threads = 1, max_bytes_ratio_before_external_distinct = 0,
        max_bytes_before_external_distinct = 1, max_untracked_memory = 0,
        max_execution_time = 60, timeout_overflow_mode = 'break'"

echo "--- limit by"
$STREAMING_CLIENT -q "
    SELECT k FROM memory_stream_spill STREAM LIMIT 1 BY k LIMIT 3
    SETTINGS max_threads = 1, max_bytes_ratio_before_external_limit_by = 0,
        max_bytes_before_external_limit_by = 1, max_untracked_memory = 0,
        max_execution_time = 60, timeout_overflow_mode = 'break'"

$STREAMING_CLIENT -q "DROP TABLE memory_stream_spill"
