#!/usr/bin/env bash
# Tags: no-fasttest

# A stream from a `FileLog` table without `BOUNDED` never ends by itself: `DISTINCT` and `LIMIT BY` over it do not spill
# to disk (the spilled rows would wait for the end of the input), and the query is planned as a streaming query,
# so an aggregation over it is rejected.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$dir"
mkdir -p "$dir"

seq 0 19 > "$dir/a.log"

$STREAMING_CLIENT -q "CREATE TABLE file_log (k UInt64) ENGINE = FileLog('$dir/*.log', 'CSV') SETTINGS max_block_size = 1, poll_timeout_ms = 10"

echo "DISTINCT"
$STREAMING_CLIENT -q "SELECT DISTINCT k FROM file_log STREAM LIMIT 10
    SETTINGS max_bytes_before_external_distinct = 1, max_bytes_ratio_before_external_distinct = 0 FORMAT CSV" | tr '\n' ' '
echo

echo "LIMIT BY"
$STREAMING_CLIENT -q "SELECT k FROM file_log STREAM LIMIT 1 BY k LIMIT 10
    SETTINGS max_bytes_before_external_limit_by = 1, max_bytes_ratio_before_external_limit_by = 0 FORMAT CSV" | tr '\n' ' '
echo

echo "Aggregation"
$STREAMING_CLIENT -q "EXPLAIN PIPELINE SELECT count() FROM file_log STREAM" 2>&1 | grep -o -m1 "ILLEGAL_STREAM"
$STREAMING_CLIENT -q "SELECT count() FROM file_log STREAM BOUNDED"

$STREAMING_CLIENT -q "DROP TABLE file_log"
rm -rf "$dir"
